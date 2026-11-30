from pyspark.sql import SparkSession
from pyspark.sql.avro.functions import from_avro
from pyspark.sql.functions import col, window, count, regexp_extract_all, \
    explode, lit, regexp_replace, lower, coalesce, udf, trim
from pyspark.sql.types import StringType
from delta.tables import DeltaTable
import json
import pymorphy2

raw_schema = {
    'type': 'record',
    'name': 'post_msg',
    'fields': [
        {'name': 'date', 'type': 'double'},
        {'name': 'chat_id', 'type': 'long'},
        {'name': 'message_id', 'type': 'long'},
        {'name': 'username', 'type': ['null', 'string'], 'default': None},
        {'name': 'text', 'type': ['null', 'string'], 'default': None}
    ]
}

STOP_WORDS = []

morph = pymorphy2.MorphAnalyzer()

@udf(StringType())
def lemmatize_and_filter(word):
    if not word:
        return None
    parsed = morph.parse(word)[0]
    lemma = parsed.normal_form
    
    if 'NOUN' not in parsed.tag and 'NPRO' not in parsed.tag:
        return None
        
    return lemma


def stop_words():
    with open('stop-words-russian.txt', 'rt', encoding='utf-8') as file:
        for row in file:
            STOP_WORDS.append(row.strip('\n'))


NAME_RE = r"(?<=[,«\"( \t])(?<![.!?] )(?<![.!?]  )([А-ЯЁ][а-яё]+(?:-[А-ЯЁ][а-яё]+)?)(?![\w-])"


def spark_stream():
    spark = (
        SparkSession.builder
        .appName('Transformer')
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    bronze_path = '/opt/spark-data/delta/bronze'
    bronze_ckpt = '/opt/spark-data/checkpoints/kafka_to_bronze'

    raw_stream = (
        spark.readStream
        .format('kafka')
        .option("kafka.bootstrap.servers", "kafka:33333")
        .option("subscribe", "telegram_messages")
        .option("failOnDataLoss", "false")
        .option("kafka.max.block.ms", "60000")
        .option("kafka.metadata.max.age.ms", "5000")
        .load()
    )

    parsed_data = (
        raw_stream
        .select(from_avro(col('value'), json.dumps(raw_schema)).alias('data'))
        .select('data.*')
        .withColumn('date', col('date').cast('timestamp'))
        .withColumn('username', coalesce(col('username'), lit('Вести')))
        .filter(col('text').isNotNull())
    )

    if not DeltaTable.isDeltaTable(spark, bronze_path):
        print(f"Создаем пустую Delta-таблицу по пути {bronze_path}...")
        empty_df = spark.createDataFrame([], parsed_data.schema)
        (
            empty_df
            .write
            .format('delta')
            .mode('overwrite')
            .save(bronze_path)
        )

    def kafka_to_bronze(batch_df, batch_id):
        if batch_df.isEmpty():
            return

        (
            batch_df
            .write
            .format('delta')
            .mode('append')
            .option('mergeSchema', 'true')
            .save(bronze_path)
        )

    bronze_query = (
        parsed_data.writeStream
        .foreachBatch(kafka_to_bronze)
        .trigger(processingTime='30 seconds')
        .option('checkpointLocation', bronze_ckpt)
        .start()
    )

    def read_bronze():
        return spark.readStream.format('delta').load(bronze_path)

    ### Задание 1
    agg_30s = (
        read_bronze()
        .withWatermark('date', '30 seconds')
        .groupBy(window('date', '30 seconds'), 'username')
        .agg(count('message_id').alias('channel_msg'))
        .select(
            col('window.start').alias('start_at'),
            col('window.end').alias('ended_at'),
            col('username').alias('channel'),
            col('channel_msg')
        )
    )

    agg_1m = (
        read_bronze()
        .withWatermark('date', '1 minute')
        .groupBy(window('date', '1 minute'), 'username')
        .agg(count('message_id').alias('channel_msg'))
        .select(
            col('window.start').alias('start_at'),
            col('window.end').alias('ended_at'),
            col('username').alias('channel'),
            col('channel_msg')
        )
    )

    agg_10m = (
        read_bronze()
        .withWatermark('date', '2 minutes')
        .groupBy(window('date', '10 minutes'), 'username')
        .agg(count('message_id').alias('channel_msg'))
        .select(
            col('window.start').alias('start_at'),
            col('window.end').alias('ended_at'),
            col('username').alias('channel'),
            col('channel_msg')
        )
    )

    query_30s = (
        agg_30s.writeStream
        .outputMode('append')
        .trigger(processingTime='30 seconds')
        .format('delta')
        .option("checkpointLocation", "/opt/spark-data/checkpoints/agg_30s")
        .start('/opt/spark-data/delta/agg_30s')
    )

    query_1m = (
        agg_1m.writeStream
        .outputMode('append')
        .trigger(processingTime='60 seconds')
        .format('delta')
        .option("checkpointLocation", "/opt/spark-data/checkpoints/agg_1m")
        .start("/opt/spark-data/delta/agg_1m")
    )

    query_10m = (
        agg_10m.writeStream
        .outputMode('append')
        .trigger(processingTime='600 seconds')
        .format('delta')
        .option("checkpointLocation", "/opt/spark-data/checkpoints/agg_10m")
        .start("/opt/spark-data/delta/agg_10m")
    )

    ### Задание 2–3
    stop_words_list = list(set(STOP_WORDS))

    proper_names_base = (
        read_bronze()
        .filter(col('text').isNotNull())
        .withColumn(
            'proper_word',
            explode(regexp_extract_all('text', lit(NAME_RE), 1))  
        )
        .withColumn('proper_word', lower(trim(col('proper_word'))))
        .withColumn('proper_word', lemmatize_and_filter(col('proper_word')))
        .filter(col('proper_word').isNotNull())
        .filter(~col('proper_word').isin(stop_words_list))
    )

    proper_names = (
        proper_names_base
        .groupBy('proper_word')
        .agg(count('*').alias('cnt'))
        .select('proper_word', 'cnt')
    )

    proper_query = (
        proper_names.writeStream
        .format('delta')
        .trigger(processingTime='1 minute')
        .outputMode('complete')
        .option('checkpointLocation', '/opt/spark-data/checkpoints/proper_query')
        .start('/opt/spark-data/delta/proper_query')
    )

    proper_names_by_channels = (
        proper_names_base
        .groupBy('username', 'proper_word')
        .agg(count('*').alias('cnt'))
        .select(col('username').alias('channel'), 'proper_word', 'cnt')
    )

    proper_query_by_channels = (
        proper_names_by_channels.writeStream
        .format('delta')
        .outputMode('complete')
        .trigger(processingTime='5 minutes')
        .option('checkpointLocation', '/opt/spark-data/checkpoints/proper_query_by_channels')
        .start('/opt/spark-data/delta/proper_query_by_channels')
    )

    all_queries = [
        bronze_query,
        query_30s, query_1m, query_10m,
        proper_query, proper_query_by_channels,
    ]

    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        pass
    finally:
        for q in all_queries:
            if q.exception():
                print(f"=== ОШИБКА В ПОТОКЕ {q.name or q.id} ===")
                print(q.exception())
            if q.isActive:
                q.stop()
        spark.stop()


if __name__ == "__main__":
    stop_words()
    spark_stream()