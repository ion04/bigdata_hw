from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, count
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType


def spark_stream():
    spark = (
        SparkSession.builder
        .appName('Consumer')
        .getOrCreate()
    )
    
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream
        .format('kafka')
        .option("kafka.bootstrap.servers", "kafka:33333")
        .option("subscribe", "telegram_messages")
        .option("startingOffsets", "earliest")
        .load()
    )

    schema = StructType([
        StructField('date', DoubleType()),
        StructField('chat_id', LongType()),
        StructField('message_id', LongType()),
        StructField('username', StringType())
    ])

    parsed_data = (
        raw_stream
        .select(
            from_json(col('value').cast('string'), schema).alias('data')
        )
        .select('data.*')
        .withColumn('date', col('date').cast('timestamp'))
    )

    agg_data = (
        parsed_data
        .withWatermark('date', '30 seconds')
        .groupBy(window('date', '1 minutes'), 'username')
        .agg(count('message_id').alias('user_msgs'))
    )

    query = (
        agg_data.writeStream
        .outputMode('append')
        .format('delta')
        .option("checkpointLocation", "/opt/spark-data/checkpoints/one_min_stats")
        .start("/opt/spark-data/delta/one_min_stats")
    )

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        query.stop()
    finally:
        spark.stop()

if __name__ == "__main__":
    spark_stream()