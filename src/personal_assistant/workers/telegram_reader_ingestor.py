from __future__ import annotations

import asyncio
import traceback
from datetime import UTC, datetime

from aiogram import Bot
from aiogram.types import Update

from ..config import settings
from ..db import SessionLocal
from ..models import SourceType
from ..repos import (
    get_cursor,
    get_setting,
    get_user_by_tg_user_id,
    list_enabled_sources,
    log_app_error,
    set_cursor,
    upsert_message,
)
from ..k8s_secrets import K8sSecretStore


MAX_MESSAGE_TEXT_LEN = 12000


def _message_from_update(update: Update):
    return update.message or update.channel_post or update.edited_message or update.edited_channel_post


def _chat_label(msg) -> str:
    chat = msg.chat
    return (chat.title or chat.full_name or chat.username or str(chat.id))[:255]


def _sender_label(msg) -> str:
    if msg.from_user:
        return str(msg.from_user.id)
    if msg.sender_chat:
        return str(msg.sender_chat.id)
    return ""


async def process_source(source_id: int, secret_name: str) -> None:
    secret = K8sSecretStore().get_secret(secret_name)
    token = secret["BOT_TOKEN"]
    bot = Bot(token=token)

    try:
        async with SessionLocal() as session:
            cursor = await get_cursor(session, source_id, "tg_reader:last_update_id")
        offset = int(cursor) + 1 if cursor else None

        updates = await bot.get_updates(
            offset=offset,
            timeout=25,
            allowed_updates=["message", "channel_post", "edited_message", "edited_channel_post"],
        )

        max_update_id = int(cursor) if cursor else 0
        for upd in updates:
            max_update_id = max(max_update_id, upd.update_id)
            msg = _message_from_update(upd)
            if not msg:
                continue

            text = (msg.text or msg.caption or "").strip()
            if not text:
                continue
            text = text[:MAX_MESSAGE_TEXT_LEN]

            sent_at = msg.date or datetime.now(UTC)
            if sent_at.tzinfo is None:
                sent_at = sent_at.replace(tzinfo=UTC)

            channel_key = f"tg_reader:{msg.chat.id}"
            external_id = str(msg.message_id)
            sender = _sender_label(msg)

            async with SessionLocal() as session:
                await upsert_message(
                    session,
                    source_id=source_id,
                    channel_key=channel_key,
                    channel_name=_chat_label(msg),
                    external_id=external_id,
                    sender=sender,
                    sent_at=sent_at,
                    text=text,
                    raw_payload={
                        "update_id": upd.update_id,
                        "message_id": msg.message_id,
                        "chat_id": msg.chat.id,
                        "chat_type": msg.chat.type,
                        "sender_id": sender,
                    },
                )

        if updates:
            async with SessionLocal() as session:
                await set_cursor(session, source_id, "tg_reader:last_update_id", str(max_update_id))
    finally:
        await bot.session.close()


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
                sources = await list_enabled_sources(session, SourceType.telegram_reader)

            for source in sources:
                secret_name = source.config.get("secret_name", "")
                if not secret_name:
                    continue
                try:
                    await process_source(source.id, secret_name)
                except Exception as ex:
                    async with SessionLocal() as session:
                        await log_app_error(
                            session,
                            service="telegram_reader_ingestor",
                            source_id=source.id,
                            error_message=str(ex),
                            details=traceback.format_exc(),
                        )
        except Exception as ex:
            async with SessionLocal() as session:
                await log_app_error(
                    session,
                    service="telegram_reader_ingestor",
                    error_message=str(ex),
                    details=traceback.format_exc(),
                )

        await asyncio.sleep(await _effective_poll_interval_seconds())


if __name__ == "__main__":
    asyncio.run(run_forever())
