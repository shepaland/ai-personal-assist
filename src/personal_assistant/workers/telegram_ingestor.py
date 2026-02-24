from __future__ import annotations

import asyncio
import logging
import re
import traceback
from datetime import UTC

from telethon import TelegramClient
from telethon.sessions import StringSession

from ..config import settings
from ..db import SessionLocal
from ..k8s_secrets import K8sSecretStore
from ..models import SourceType
from ..repos import (
    get_cursor,
    get_setting,
    get_user_by_tg_user_id,
    list_enabled_sources,
    list_watches,
    log_app_error,
    set_cursor,
    upsert_message,
)

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("telegram_ingestor")

MAX_MESSAGE_TEXT_LEN = 12000


def _dialog_key(dialog_id: int) -> str:
    return f"tg:{dialog_id}"


def _extract_mentions(text: str) -> list[str]:
    return [m.lower() for m in re.findall(r"@([A-Za-z0-9_]{3,})", text or "")]


async def process_source(source_id: int, secret_name: str) -> None:
    secret = K8sSecretStore().get_secret(secret_name)
    api_id = int(secret["API_ID"])
    api_hash = secret["API_HASH"]
    session_string = secret["SESSION_STRING"]

    client = TelegramClient(StringSession(session_string), api_id, api_hash)
    await client.connect()

    async with SessionLocal() as session:
        watches = await list_watches(session, source_id)
        watch_set = {w.chat_key for w in watches}

    async for dialog in client.iter_dialogs():
        channel_key = _dialog_key(dialog.id)
        if watch_set and channel_key not in watch_set:
            continue

        async with SessionLocal() as session:
            cursor = await get_cursor(session, source_id, f"tg:{dialog.id}:last_message_id")
            min_id = int(cursor) if cursor else 0

        max_id_seen = min_id
        async for msg in client.iter_messages(dialog.id, min_id=min_id, reverse=True):
            if not msg.message:
                continue
            text = msg.message[:MAX_MESSAGE_TEXT_LEN]
            sent_at = msg.date
            if sent_at.tzinfo is None:
                sent_at = sent_at.replace(tzinfo=UTC)

            sender = str(msg.sender_id or "")
            sender_username = ""
            reply_to_sender_id = ""
            reply_to_sender_username = ""
            mentions = _extract_mentions(msg.message)

            try:
                sender_obj = await msg.get_sender()
                sender_username = (getattr(sender_obj, "username", "") or "").lower()
            except Exception:
                pass
            if msg.is_reply:
                try:
                    replied = await msg.get_reply_message()
                    reply_to_sender_id = str(getattr(replied, "sender_id", "") or "")
                    replied_sender = await replied.get_sender()
                    reply_to_sender_username = (getattr(replied_sender, "username", "") or "").lower()
                except Exception:
                    pass

            async with SessionLocal() as session:
                await upsert_message(
                    session,
                    source_id=source_id,
                    channel_key=channel_key,
                    channel_name=(dialog.name or channel_key)[:255],
                    external_id=str(msg.id),
                    sender=sender,
                    sent_at=sent_at,
                    text=text,
                    raw_payload={
                        "dialog_id": dialog.id,
                        "message_id": msg.id,
                        "sender_id": sender,
                        "sender_username": sender_username,
                        "mentions": mentions,
                        "reply_to_sender_id": reply_to_sender_id,
                        "reply_to_sender_username": reply_to_sender_username,
                    },
                )
            max_id_seen = max(max_id_seen, msg.id)

        if max_id_seen > min_id:
            async with SessionLocal() as session:
                await set_cursor(session, source_id, f"tg:{dialog.id}:last_message_id", str(max_id_seen))

    await client.disconnect()


async def _effective_poll_interval_seconds() -> int:
    default = max(5, min(3600, int(settings.poll_interval_seconds)))
    superuser_tg_id = settings.bot_superuser_user_id or settings.bot_allowlist_user_id
    if not superuser_tg_id:
        return default
    try:
        async with SessionLocal() as session:
            user = await get_user_by_tg_user_id(session, superuser_tg_id)
            if not user:
                return default
            raw = await get_setting(session, user.id, "poll_interval_seconds", str(default))
        return max(5, min(3600, int(raw)))
    except Exception:
        return default


async def run_forever() -> None:
    while True:
        try:
            async with SessionLocal() as session:
                sources = await list_enabled_sources(session, SourceType.telegram)

            for source in sources:
                secret_name = source.config.get("secret_name", "")
                if not secret_name:
                    continue
                try:
                    await process_source(source.id, secret_name)
                except Exception as ex:
                    log.exception("source %s failed: %s", source.id, ex)
                    async with SessionLocal() as session:
                        await log_app_error(
                            session,
                            service="telegram_ingestor",
                            source_id=source.id,
                            error_message=str(ex),
                            details=traceback.format_exc(),
                        )
        except Exception as ex:
            log.exception("loop failed: %s", ex)
            async with SessionLocal() as session:
                await log_app_error(
                    session,
                    service="telegram_ingestor",
                    error_message=str(ex),
                    details=traceback.format_exc(),
                )

        await asyncio.sleep(await _effective_poll_interval_seconds())


if __name__ == "__main__":
    asyncio.run(run_forever())
