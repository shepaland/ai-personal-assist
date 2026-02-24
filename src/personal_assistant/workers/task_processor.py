from __future__ import annotations

import asyncio
import logging
import traceback
from datetime import datetime
from typing import Any

from ..config import settings
from ..db import SessionLocal
from ..deepseek_client import DeepSeekClient
from ..models import CallTarget, SourceType, TaskStatus
from ..repos import (
    chunk_strings,
    get_cursor,
    get_source_max_created_at,
    get_setting,
    get_recent_messages_for_channel,
    get_user_by_tg_user_id,
    list_active_channels_since,
    list_enabled_sources,
    log_app_error,
    set_cursor,
    upsert_setting,
    upsert_task,
)

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("task_processor")


def _aliases_csv(value: str) -> set[str]:
    return {x.strip().lower() for x in value.split(",") if x.strip()}


OWNER_TG_ALIASES = _aliases_csv(settings.owner_tg_aliases)
OWNER_EMAIL_ALIASES = _aliases_csv(settings.owner_email_aliases)


class StubDeepSeekClient:
    def tasks_from_context(self, context: str) -> list[dict[str, Any]]:
        sample = (context or "").strip().splitlines()[-1:] or ["loadtest task"]
        seed = abs(hash(sample[0])) % 1_000_000
        return [
            {
                "title": f"НТ: synthetic task {seed}",
                "description": f"Generated in loadtest mode. seed={seed}",
                "uncertain": False,
                "dedupe_key": f"loadtest-{seed}",
                "call_target": "other",
                "target_reason": "loadtest_stub",
                "target_confidence": 100,
            }
        ]


def _target_hints(raw: dict[str, Any], channel_key: str) -> list[str]:
    hints: list[str] = []
    if channel_key.startswith("tg:"):
        mentions = {m.lower() for m in (raw.get("mentions") or [])}
        reply_user = (raw.get("reply_to_sender_username") or "").lower()
        if OWNER_TG_ALIASES.intersection(mentions):
            hints.append("tg_mention_owner")
        if reply_user and reply_user in OWNER_TG_ALIASES:
            hints.append("tg_reply_to_owner")
    if channel_key.startswith("email:"):
        to_cc = f"{raw.get('to', '')} {raw.get('cc', '')}".lower()
        if any(alias in to_cc for alias in OWNER_EMAIL_ALIASES):
            hints.append("email_to_owner_alias")
        if raw.get("to") or raw.get("cc"):
            hints.append("email_has_explicit_addressee")
    return hints


def _map_call_target(value: str) -> CallTarget:
    normalized = (value or "").strip().lower()
    if normalized == CallTarget.all_participants.value:
        return CallTarget.all_participants
    if normalized == CallTarget.email_addressee.value:
        return CallTarget.email_addressee
    if normalized == CallTarget.shepaland.value:
        return CallTarget.shepaland
    return CallTarget.other


def _safe_confidence(value: Any) -> int:
    try:
        return max(0, min(100, int(value)))
    except Exception:
        return 0


def _build_context(rows: list) -> str:
    lines: list[str] = []
    for r in rows:
        raw = r.raw_payload or {}
        hints = _target_hints(raw, r.channel_key)
        lines.append(
            f"[{r.sent_at.isoformat()}] channel={r.channel_key} sender={r.sender} "
            f"hints={','.join(hints) if hints else '-'} text={r.text}"
        )
    return "\n".join(lines)


async def process_source(source_id: int, user_id: int, llm: DeepSeekClient) -> None:
    cursor_key = "task_processor:last_message_created_at"

    def _parse_dt(raw: str | None) -> datetime | None:
        if not raw:
            return None
        value = raw.strip()
        if not value:
            return None
        if value.endswith("Z"):
            value = value[:-1] + "+00:00"
        try:
            return datetime.fromisoformat(value)
        except Exception:
            return None

    async with SessionLocal() as session:
        force_hours = await get_setting(session, user_id, "force_reprocess_hours", "")
        context_hours = int(await get_setting(session, user_id, "context_hours", "24"))
        cursor_raw = await get_cursor(session, source_id, cursor_key)
        cursor_dt = _parse_dt(cursor_raw)
        if force_hours:
            context_hours = int(force_hours)
            cursor_dt = None  # explicit reprocess ignores source cursor
        channels = await list_active_channels_since(session, source_id, cursor_dt, context_hours)

    for channel in channels:
        async with SessionLocal() as session:
            msgs = await get_recent_messages_for_channel(session, source_id, channel, context_hours)
        if not msgs:
            continue

        context = _build_context(msgs)
        chunks = chunk_strings([context], max_chars=12000)
        tasks: list[dict] = []
        for c in chunks:
            tasks.extend(llm.tasks_from_context(c))

        run_id = ""
        if msgs:
            latest_payload = msgs[-1].raw_payload or {}
            run_id = str(latest_payload.get("nt_run_id") or "")

        async with SessionLocal() as session:
            for task in tasks:
                if not task.get("title") or not task.get("dedupe_key"):
                    continue
                llm_payload = dict(task)
                if run_id:
                    llm_payload["nt_run_id"] = run_id
                await upsert_task(
                    session,
                    source_id=source_id,
                    channel_key=channel,
                    title=task["title"][:500],
                    description=(task.get("description") or "")[:4000],
                    uncertain=bool(task.get("uncertain", False)),
                    status=TaskStatus.new,
                    call_target=_map_call_target(task.get("call_target", "")),
                    target_reason=(task.get("target_reason") or "")[:1000],
                    target_confidence=_safe_confidence(task.get("target_confidence", 0)),
                    dedupe_key=task["dedupe_key"][:255],
                    llm_payload=llm_payload,
                )

    async with SessionLocal() as session:
        max_created = await get_source_max_created_at(session, source_id)
        if max_created:
            await set_cursor(session, source_id, cursor_key, max_created.isoformat())
        # clear one-shot override
        await upsert_setting(session, user_id, "force_reprocess_hours", "")


async def _loadtest_mode_enabled() -> bool:
    superuser_tg_id = settings.bot_superuser_user_id or settings.bot_allowlist_user_id
    if not superuser_tg_id:
        return False
    async with SessionLocal() as session:
        user = await get_user_by_tg_user_id(session, superuser_tg_id)
        if not user:
            return False
        mode = (await get_setting(session, user.id, "nt_mode_enabled", "false")).strip().lower()
        running = (await get_setting(session, user.id, "nt_running", "false")).strip().lower()
        stub = (await get_setting(session, user.id, "llm_stub_enabled", mode)).strip().lower()
    return stub in {"1", "true", "yes", "on"} or running in {"1", "true", "yes", "on"}


async def _nt_running_enabled() -> bool:
    superuser_tg_id = settings.bot_superuser_user_id or settings.bot_allowlist_user_id
    if not superuser_tg_id:
        return False
    async with SessionLocal() as session:
        user = await get_user_by_tg_user_id(session, superuser_tg_id)
        if not user:
            return False
        running = (await get_setting(session, user.id, "nt_running", "false")).strip().lower()
    return running in {"1", "true", "yes", "on"}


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
    if not settings.deepseek_api_key:
        raise RuntimeError("DEEPSEEK_API_KEY is empty")

    while True:
        try:
            loadtest_mode = await _loadtest_mode_enabled()
            llm = StubDeepSeekClient() if loadtest_mode else DeepSeekClient()
            async with SessionLocal() as session:
                tg_sources = await list_enabled_sources(session, SourceType.telegram)
                tg_reader_sources = await list_enabled_sources(session, SourceType.telegram_reader)
                email_sources = await list_enabled_sources(session, SourceType.email)
                sources = tg_sources + tg_reader_sources + email_sources
                if await _nt_running_enabled():
                    loadtest_sources = await list_enabled_sources(session, SourceType.loadtest)
                    sources += loadtest_sources

            for source in sources:
                try:
                    await process_source(source.id, source.user_id, llm)
                except Exception as ex:
                    log.exception("source %s failed: %s", source.id, ex)
                    async with SessionLocal() as session:
                        await log_app_error(
                            session,
                            service="task_processor",
                            source_id=source.id,
                            error_message=str(ex),
                            details=traceback.format_exc(),
                        )
        except Exception as ex:
            log.exception("loop failed: %s", ex)
            async with SessionLocal() as session:
                await log_app_error(
                    session,
                    service="task_processor",
                    error_message=str(ex),
                    details=traceback.format_exc(),
                )

        await asyncio.sleep(await _effective_poll_interval_seconds())


if __name__ == "__main__":
    asyncio.run(run_forever())
