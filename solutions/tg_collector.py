#!/usr/bin/env python3
import argparse
import asyncio
import json
import logging
import os

import socks
from dotenv import load_dotenv
from kafka import KafkaProducer
from telethon import TelegramClient, events
from telethon.tl.types import PeerChannel
from telethon.tl.functions.channels import JoinChannelRequest, LeaveChannelRequest

log = logging.getLogger("tg-kafka")

CHANNELS = [
    1050820672, 1149896996, 1101170442, 1036362176,
    1310155678, 1001872252, 1054549314, 1073571855,
]


def build_client() -> TelegramClient:
    load_dotenv()
    return TelegramClient(
        "base_session",
        int(os.environ["TG_API_ID"]),
        os.environ["TG_API_HASH"],
        proxy=(socks.SOCKS5, os.environ["WINDOWS_HOST_IP"], int(os.environ["PROXY_PORT"])),
    )


def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
        linger_ms=100,
        acks=1,
    )


async def resolve_entities(client: TelegramClient, channels: list):
    await client.get_dialogs()
    entities = []
    for ch in channels:
        try:
            entities.append(await client.get_input_entity(PeerChannel(ch)))
        except Exception:
            log.exception("cannot resolve %s", ch)
    return entities


async def join_all(client: TelegramClient, entities: list):
    joined = []
    for entity in entities:
        try:
            await client(JoinChannelRequest(entity))
            joined.append(entity)
            log.info("joined %s", getattr(entity, "channel_id", entity))
        except Exception:
            log.exception("join failed: %s", getattr(entity, "channel_id", entity))
    return joined


async def leave_all(client: TelegramClient, entities: list):
    for entity in entities:
        try:
            await client(LeaveChannelRequest(entity))
            log.info("left %s", getattr(entity, "channel_id", entity))
        except Exception:
            log.exception("leave failed: %s", getattr(entity, "channel_id", entity))


def register_handler(client: TelegramClient, producer: KafkaProducer, topic: str, channels: list):
    target_peers = [PeerChannel(c) for c in channels]

    @client.on(events.NewMessage(chats=target_peers))
    async def handler(event):
        sender = await event.get_sender()
        payload = {
            "date":       event.message.date.timestamp(),
            "chat_id":    event.chat_id,
            "message_id": event.message.id,
            "username":   getattr(sender, "username", None)
        }
        producer.send(topic, key=event.chat_id, value=payload)


async def run_listen(client: TelegramClient, channels: list, leave_on_exit: bool):
    async with client:
        entities = await resolve_entities(client, channels)
        joined = await join_all(client, entities)
        log.info("listening on %d/%d channels", len(joined), len(channels))

        try:
            await client.run_until_disconnected()
        except (asyncio.CancelledError, KeyboardInterrupt):
            log.info("shutdown requested")
        finally:
            if leave_on_exit and joined:
                if not client.is_connected():
                    log.warning("client disconnected — channels not left, run --leave later")
                else:
                    await leave_all(client, joined)


async def run_leave(client: TelegramClient, channels: list):
    async with client:
        entities = await resolve_entities(client, channels)
        await leave_all(client, entities)


def main():
    parser = argparse.ArgumentParser(description="Telegram → Kafka collector")

    parser.add_argument("--topic", default="telegram_messages")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    client = build_client()

    producer = build_producer()
    register_handler(client, producer, args.topic, CHANNELS)

    try:
        asyncio.run(run_listen(client, CHANNELS, leave_on_exit=False))
    except KeyboardInterrupt:
        log.info("interrupted")
    finally:
        producer.flush()
        producer.close()
        log.info("producer closed")


if __name__ == "__main__":
    main()