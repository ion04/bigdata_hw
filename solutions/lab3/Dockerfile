FROM python:3.13-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    telethon \
    kafka-python \
    python-dotenv \
    pysocks \
    fastavro

COPY tg_collector.py /app/tg_collector.py
COPY avro_utils.py /app/avro_utils.py

CMD ["python", "-u", "tg_collector.py"]