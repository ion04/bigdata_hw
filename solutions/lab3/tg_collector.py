#!/usr/bin/env python3
import asyncio
import logging
import os
from avro_utils import serialize_avro

import socks
from dotenv import load_dotenv
from kafka import KafkaProducer
from telethon import TelegramClient, events
from telethon.tl.types import PeerChannel

log = logging.getLogger("tg-kafka")

CHANNELS = [
    1050820672, 1149896996, 1101170442, 1036362176,
    1310155678, 1001872252, 1054549314, 1073571855,
]

CHANNELS_name = [
    "@tass_agency",
    "@interfaxonline",
    "@rian_ru",
    "@rt_russian",
    "@rentv_news",
    "@vestiru",
    "@ntvnews",
    "@news_1tv",
]


def build_client() -> TelegramClient:
    load_dotenv()
    return TelegramClient(
        "base_session",
        int(os.environ["TG_API_ID"]),
        os.environ["TG_API_HASH"],
        proxy=(socks.SOCKS5, os.environ["WINDOWS_HOST_IP"],
                int(os.environ["PROXY_PORT"])),
    )

def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        value_serializer=serialize_avro,
        key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
        linger_ms=100,
        acks=1,
    )

def register_handler(client: TelegramClient, producer: KafkaProducer, topic: str, channels: list):
    target_peers = [PeerChannel(c) for c in channels]

    @client.on(events.NewMessage(chats=target_peers))
    async def handler(event):
        sender = await event.get_sender()
        payload = {
            "date":       event.message.date.timestamp(),
            "chat_id":    event.chat_id,
            "message_id": event.message.id,
            "username":   getattr(sender, "username", "vestiru"),
            "text":       event.raw_text
        }
        producer.send(topic, key=event.chat_id, value=payload)


async def run_listen(client: TelegramClient):
    async with client:
        try:
            await client.run_until_disconnected()
        except (asyncio.CancelledError, KeyboardInterrupt):
            log.info("shutdown requested")
        

def main():

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    client = build_client()

    producer = build_producer()
    register_handler(client, producer, "telegram_messages", CHANNELS)

    try:
        asyncio.run(run_listen(client))
    except KeyboardInterrupt:
        log.info("interrupted")
    finally:
        producer.flush()
        producer.close()
        log.info("producer closed")


if __name__ == "__main__":
    main()