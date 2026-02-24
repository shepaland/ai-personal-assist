from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import Select, delete, func, or_, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from .models import (
    AppErrorLog,
    AppSetting,
    AppUser,
    CallTarget,
    Message,
    Source,
    SourceCursor,
    SourceType,
    Task,
    TaskStatus,
    TelegramReaderBot,
    TelegramWatch,
)


def utcnow() -> datetime:
    return datetime.now(UTC)


async def get_or_create_user(session: AsyncSession, tg_user_id: int) -> AppUser:
    user = await session.scalar(select(AppUser).where(AppUser.tg_user_id == tg_user_id))
    if user:
        return user
    user = AppUser(tg_user_id=tg_user_id, enabled=True, created_at=utcnow())
    session.add(user)
    await session.commit()
    await session.refresh(user)
    return user


async def upsert_source(
    session: AsyncSession,
    user_id: int,
    source_type: SourceType,
    name: str,
    config: dict[str, Any],
    enabled: bool = True,
) -> Source:
    existing = await session.scalar(
        select(Source).where(Source.user_id == user_id, Source.type == source_type, Source.name == name)
    )
    now = utcnow()
    if existing:
        existing.config = config
        existing.enabled = enabled
        existing.updated_at = now
        await session.commit()
        await session.refresh(existing)
        return existing

    source = Source(
        user_id=user_id,
        type=source_type,
        name=name,
        enabled=enabled,
        config=config,
        created_at=now,
        updated_at=now,
    )
    session.add(source)
    await session.commit()
    await session.refresh(source)
    return source


async def list_sources(session: AsyncSession, user_id: int) -> list[Source]:
    rows = await session.scalars(select(Source).where(Source.user_id == user_id).order_by(Source.id))
    return list(rows)


async def get_source(session: AsyncSession, source_id: int) -> Source | None:
    return await session.get(Source, source_id)


async def get_user(session: AsyncSession, user_id: int) -> AppUser | None:
    return await session.get(AppUser, user_id)


async def get_user_by_tg_user_id(session: AsyncSession, tg_user_id: int) -> AppUser | None:
    return await session.scalar(select(AppUser).where(AppUser.tg_user_id == tg_user_id))


async def list_users(session: AsyncSession) -> list[AppUser]:
    rows = await session.scalars(select(AppUser).order_by(AppUser.id))
    return list(rows)


async def set_user_enabled(session: AsyncSession, user_id: int, enabled: bool) -> bool:
    user = await session.get(AppUser, user_id)
    if not user:
        return False
    user.enabled = enabled
    await session.commit()
    return True


async def set_source_enabled(session: AsyncSession, source_id: int, enabled: bool) -> None:
    source = await session.get(Source, source_id)
    if not source:
        return
    source.enabled = enabled
    source.updated_at = utcnow()
    await session.commit()


async def set_source_enabled_for_user(session: AsyncSession, source_id: int, user_id: int, enabled: bool) -> bool:
    source = await session.scalar(select(Source).where(Source.id == source_id, Source.user_id == user_id))
    if not source:
        return False
    source.enabled = enabled
    source.updated_at = utcnow()
    await session.commit()
    return True


async def upsert_setting(session: AsyncSession, user_id: int, key: str, value: str) -> None:
    row = await session.scalar(select(AppSetting).where(AppSetting.user_id == user_id, AppSetting.key == key))
    if row:
        row.value = value
        row.updated_at = utcnow()
    else:
        session.add(AppSetting(user_id=user_id, key=key, value=value, updated_at=utcnow()))
    await session.commit()


async def get_setting(session: AsyncSession, user_id: int, key: str, default: str) -> str:
    row = await session.scalar(select(AppSetting).where(AppSetting.user_id == user_id, AppSetting.key == key))
    return row.value if row else default


async def add_watch(session: AsyncSession, source_id: int, chat_key: str, label: str) -> None:
    now = utcnow()
    stmt = insert(TelegramWatch).values(source_id=source_id, chat_key=chat_key, label=label, created_at=now)
    stmt = stmt.on_conflict_do_update(
        constraint="uq_tg_watch_source_chat",
        set_={"label": label},
    )
    await session.execute(stmt)
    await session.commit()


async def list_watches(session: AsyncSession, source_id: int) -> list[TelegramWatch]:
    rows = await session.scalars(select(TelegramWatch).where(TelegramWatch.source_id == source_id).order_by(TelegramWatch.id))
    return list(rows)


async def upsert_telegram_reader_bot(
    session: AsyncSession,
    source_id: int,
    secret_name: str,
    bot_id: int,
    bot_username: str,
) -> TelegramReaderBot:
    now = utcnow()
    existing = await session.scalar(select(TelegramReaderBot).where(TelegramReaderBot.source_id == source_id))
    if existing:
        existing.secret_name = secret_name
        existing.bot_id = bot_id
        existing.bot_username = bot_username
        existing.updated_at = now
        await session.commit()
        await session.refresh(existing)
        return existing

    row = TelegramReaderBot(
        source_id=source_id,
        secret_name=secret_name,
        bot_id=bot_id,
        bot_username=bot_username,
        created_at=now,
        updated_at=now,
    )
    session.add(row)
    await session.commit()
    await session.refresh(row)
    return row


async def upsert_message(
    session: AsyncSession,
    source_id: int,
    channel_key: str,
    channel_name: str,
    external_id: str,
    sender: str,
    sent_at: datetime,
    text: str,
    raw_payload: dict[str, Any],
) -> bool:
    now = utcnow()
    stmt = insert(Message).values(
        source_id=source_id,
        channel_key=channel_key,
        channel_name=channel_name,
        external_id=external_id,
        sender=sender,
        sent_at=sent_at,
        text=text,
        raw_payload=raw_payload,
        created_at=now,
    )
    stmt = stmt.on_conflict_do_nothing(constraint="uq_message_external")
    result = await session.execute(stmt)
    await session.commit()
    return bool(result.rowcount)


async def get_cursor(session: AsyncSession, source_id: int, cursor_key: str) -> str | None:
    row = await session.scalar(
        select(SourceCursor).where(SourceCursor.source_id == source_id, SourceCursor.cursor_key == cursor_key)
    )
    return row.cursor_value if row else None


async def set_cursor(session: AsyncSession, source_id: int, cursor_key: str, cursor_value: str) -> None:
    now = utcnow()
    row = await session.scalar(
        select(SourceCursor).where(SourceCursor.source_id == source_id, SourceCursor.cursor_key == cursor_key)
    )
    if row:
        row.cursor_value = cursor_value
        row.updated_at = now
    else:
        session.add(
            SourceCursor(
                source_id=source_id,
                cursor_key=cursor_key,
                cursor_value=cursor_value,
                updated_at=now,
            )
        )
    await session.commit()


async def list_enabled_sources(session: AsyncSession, source_type: SourceType) -> list[Source]:
    rows = await session.scalars(
        select(Source)
        .join(AppUser, AppUser.id == Source.user_id)
        .where(Source.type == source_type, Source.enabled.is_(True), AppUser.enabled.is_(True))
        .order_by(Source.id)
    )
    return list(rows)


async def get_recent_messages_for_channel(
    session: AsyncSession,
    source_id: int,
    channel_key: str,
    context_hours: int,
    limit: int = 500,
) -> list[Message]:
    since = utcnow() - timedelta(hours=context_hours)
    rows = await session.scalars(
        select(Message)
        .where(Message.source_id == source_id, Message.channel_key == channel_key, Message.sent_at >= since)
        .order_by(Message.sent_at.asc())
        .limit(limit)
    )
    return list(rows)


async def list_active_channels(session: AsyncSession, source_id: int, context_hours: int) -> list[str]:
    since = utcnow() - timedelta(hours=context_hours)
    rows = await session.execute(
        select(Message.channel_key)
        .where(Message.source_id == source_id, Message.sent_at >= since)
        .distinct()
    )
    return [r[0] for r in rows]


async def list_active_channels_since(
    session: AsyncSession,
    source_id: int,
    since_created_at: datetime | None,
    context_hours: int,
) -> list[str]:
    # First run (no cursor): keep existing behavior and scan context window.
    if since_created_at is None:
        return await list_active_channels(session, source_id, context_hours)
    rows = await session.execute(
        select(Message.channel_key)
        .where(Message.source_id == source_id, Message.created_at > since_created_at)
        .distinct()
    )
    return [r[0] for r in rows]


async def get_source_max_created_at(session: AsyncSession, source_id: int) -> datetime | None:
    return await session.scalar(select(func.max(Message.created_at)).where(Message.source_id == source_id))


async def upsert_task(
    session: AsyncSession,
    source_id: int,
    channel_key: str,
    title: str,
    description: str,
    uncertain: bool,
    status: TaskStatus,
    call_target: CallTarget,
    target_reason: str,
    target_confidence: int,
    dedupe_key: str,
    llm_payload: dict[str, Any],
) -> None:
    now = utcnow()
    stmt = insert(Task).values(
        source_id=source_id,
        channel_key=channel_key,
        title=title,
        description=description,
        uncertain=uncertain,
        status=status,
        call_target=call_target,
        target_reason=target_reason,
        target_confidence=target_confidence,
        dedupe_key=dedupe_key,
        llm_payload=llm_payload,
        created_at=now,
        updated_at=now,
    )
    excluded = stmt.excluded
    stmt = stmt.on_conflict_do_update(
        constraint="uq_task_dedupe",
        set_={
            "title": title,
            "description": description,
            "uncertain": uncertain,
            "call_target": call_target,
            "target_reason": target_reason,
            "target_confidence": target_confidence,
            "llm_payload": llm_payload,
            "updated_at": now,
        },
        where=or_(
            Task.title != excluded.title,
            Task.description != excluded.description,
            Task.uncertain != excluded.uncertain,
            Task.call_target != excluded.call_target,
            Task.target_reason != excluded.target_reason,
            Task.target_confidence != excluded.target_confidence,
            Task.llm_payload != excluded.llm_payload,
        ),
    )
    await session.execute(stmt)
    await session.commit()


async def list_tasks(session: AsyncSession, user_id: int, status: TaskStatus | None = None, limit: int = 50) -> list[Task]:
    source_subq: Select[tuple[int]] = select(Source.id).where(Source.user_id == user_id)
    stmt = select(Task).where(Task.source_id.in_(source_subq)).order_by(Task.updated_at.desc()).limit(limit)
    if status:
        stmt = stmt.where(Task.status == status)
    rows = await session.scalars(stmt)
    return list(rows)


async def list_open_tasks_oldest(session: AsyncSession, user_id: int, limit: int = 300) -> list[Task]:
    source_subq: Select[tuple[int]] = select(Source.id).where(Source.user_id == user_id)
    rows = await session.scalars(
        select(Task)
        .where(Task.source_id.in_(source_subq), Task.status.in_([TaskStatus.new, TaskStatus.in_progress]))
        .order_by(Task.created_at.asc())
        .limit(limit)
    )
    return list(rows)


async def get_latest_task(session: AsyncSession, user_id: int) -> Task | None:
    source_subq: Select[tuple[int]] = select(Source.id).where(Source.user_id == user_id)
    return await session.scalar(
        select(Task).where(Task.source_id.in_(source_subq)).order_by(Task.created_at.desc()).limit(1)
    )


async def get_task(session: AsyncSession, task_id: int) -> Task | None:
    return await session.get(Task, task_id)


async def get_task_for_user(session: AsyncSession, task_id: int, user_id: int) -> Task | None:
    return await session.scalar(select(Task).join(Source, Source.id == Task.source_id).where(Task.id == task_id, Source.user_id == user_id))


async def update_task_status(session: AsyncSession, task_id: int, status: TaskStatus) -> bool:
    row = await session.get(Task, task_id)
    if not row:
        return False
    row.status = status
    row.updated_at = utcnow()
    await session.commit()
    return True


async def update_task_status_for_user(session: AsyncSession, task_id: int, user_id: int, status: TaskStatus) -> bool:
    row = await get_task_for_user(session, task_id, user_id)
    if not row:
        return False
    row.status = status
    row.updated_at = utcnow()
    await session.commit()
    return True


async def delete_watch(session: AsyncSession, source_id: int, chat_key: str) -> bool:
    row = await session.scalar(
        select(TelegramWatch).where(TelegramWatch.source_id == source_id, TelegramWatch.chat_key == chat_key)
    )
    if not row:
        return False
    await session.delete(row)
    await session.commit()
    return True


async def get_message_stats_by_source(session: AsyncSession, user_id: int) -> list[tuple[int, str, str, int]]:
    rows = await session.execute(
        select(Source.id, Source.name, Source.type, func.count(Message.id))
        .join(Message, Message.source_id == Source.id)
        .where(Source.user_id == user_id)
        .group_by(Source.id, Source.name, Source.type)
        .order_by(Source.id)
    )
    return [(int(r[0]), str(r[1]), str(r[2]), int(r[3])) for r in rows]


async def get_task_stats_by_source(session: AsyncSession, user_id: int) -> list[tuple[int, str, str, int]]:
    rows = await session.execute(
        select(Source.id, Source.name, Source.type, func.count(Task.id))
        .join(Task, Task.source_id == Source.id)
        .where(Source.user_id == user_id)
        .group_by(Source.id, Source.name, Source.type)
        .order_by(Source.id)
    )
    return [(int(r[0]), str(r[1]), str(r[2]), int(r[3])) for r in rows]


async def get_nt_window_stats(session: AsyncSession, user_id: int, started_at: datetime, finished_at: datetime) -> tuple[int, int]:
    source_subq: Select[tuple[int]] = select(Source.id).where(Source.user_id == user_id, Source.type == SourceType.loadtest)
    msg_count = await session.scalar(
        select(func.count(Message.id)).where(
            Message.source_id.in_(source_subq),
            Message.created_at >= started_at,
            Message.created_at <= finished_at,
        )
    )
    task_count = await session.scalar(
        select(func.count(Task.id)).where(
            Task.source_id.in_(source_subq),
            Task.created_at >= started_at,
            Task.created_at <= finished_at,
        )
    )
    return int(msg_count or 0), int(task_count or 0)


async def get_nt_run_stats_by_run_id(session: AsyncSession, user_id: int, run_id: str) -> tuple[int, int]:
    msg_count = await session.scalar(
        text(
            """
            SELECT count(*)
            FROM messages m
            JOIN sources s ON s.id = m.source_id
            WHERE s.user_id = :user_id
              AND s.type = 'loadtest'::source_type
              AND COALESCE(m.raw_payload->>'nt_run_id','') = :run_id
            """
        ),
        {"user_id": user_id, "run_id": run_id},
    )
    task_count = await session.scalar(
        text(
            """
            SELECT count(*)
            FROM tasks t
            JOIN sources s ON s.id = t.source_id
            WHERE s.user_id = :user_id
              AND s.type = 'loadtest'::source_type
              AND COALESCE(t.llm_payload->>'nt_run_id','') = :run_id
            """
        ),
        {"user_id": user_id, "run_id": run_id},
    )
    return int(msg_count or 0), int(task_count or 0)


async def ensure_nt_runs_table(session: AsyncSession) -> None:
    # DDL is applied by migrations/init_db.sql on the database side.
    # Keep runtime path free of schema mutations to avoid permission issues.
    return


async def upsert_nt_run_started(
    session: AsyncSession,
    user_id: int,
    run_id: str,
    started_at: datetime,
    duration_seconds: int,
    rps: int,
) -> None:
    await ensure_nt_runs_table(session)
    await session.execute(
        text(
            """
            INSERT INTO nt_runs(user_id, run_id, status, started_at, duration_seconds, rps, updated_at)
            VALUES (:user_id, :run_id, 'running', :started_at, :duration_seconds, :rps, now())
            ON CONFLICT (run_id)
            DO UPDATE SET
              status='running',
              started_at=EXCLUDED.started_at,
              duration_seconds=EXCLUDED.duration_seconds,
              rps=EXCLUDED.rps,
              updated_at=now()
            """
        ),
        {
            "user_id": user_id,
            "run_id": run_id,
            "started_at": started_at,
            "duration_seconds": duration_seconds,
            "rps": rps,
        },
    )
    await session.commit()


async def finalize_nt_run(
    session: AsyncSession,
    user_id: int,
    run_id: str,
    started_at: datetime,
    finished_at: datetime,
    duration_seconds: int,
    rps: int,
    sent_messages: int,
    db_messages: int,
    db_tasks: int,
) -> None:
    await ensure_nt_runs_table(session)
    await session.execute(
        text(
            """
            INSERT INTO nt_runs(
              user_id, run_id, status, started_at, finished_at, duration_seconds, rps,
              sent_messages, db_messages, db_tasks, updated_at
            )
            VALUES (
              :user_id, :run_id, 'finished', :started_at, :finished_at, :duration_seconds, :rps,
              :sent_messages, :db_messages, :db_tasks, now()
            )
            ON CONFLICT (run_id)
            DO UPDATE SET
              status='finished',
              started_at=EXCLUDED.started_at,
              finished_at=EXCLUDED.finished_at,
              duration_seconds=EXCLUDED.duration_seconds,
              rps=EXCLUDED.rps,
              sent_messages=EXCLUDED.sent_messages,
              db_messages=EXCLUDED.db_messages,
              db_tasks=EXCLUDED.db_tasks,
              updated_at=now()
            """
        ),
        {
            "user_id": user_id,
            "run_id": run_id,
            "started_at": started_at,
            "finished_at": finished_at,
            "duration_seconds": duration_seconds,
            "rps": rps,
            "sent_messages": sent_messages,
            "db_messages": db_messages,
            "db_tasks": db_tasks,
        },
    )
    await session.commit()


async def list_nt_runs(session: AsyncSession, user_id: int, limit: int = 10) -> list[dict[str, Any]]:
    await ensure_nt_runs_table(session)
    rows = await session.execute(
        text(
            """
            SELECT run_id, status, started_at, finished_at, duration_seconds, rps, sent_messages, db_messages, db_tasks
            FROM nt_runs
            WHERE user_id = :user_id
            ORDER BY started_at DESC
            LIMIT :limit
            """
        ),
        {"user_id": user_id, "limit": limit},
    )
    result: list[dict[str, Any]] = []
    for r in rows:
        result.append(
            {
                "run_id": str(r[0]),
                "status": str(r[1]),
                "started_at": r[2].isoformat() if r[2] else "",
                "finished_at": r[3].isoformat() if r[3] else "",
                "duration_seconds": int(r[4] or 0),
                "rps": int(r[5] or 0),
                "sent_messages": int(r[6] or 0),
                "db_messages": int(r[7] or 0),
                "db_tasks": int(r[8] or 0),
            }
        )
    return result


async def cleanup_loadtest_artifacts(session: AsyncSession, user_id: int) -> dict[str, int]:
    source_ids = list(
        await session.scalars(select(Source.id).where(Source.user_id == user_id, Source.type == SourceType.loadtest))
    )
    if not source_ids:
        await ensure_nt_runs_table(session)
        nt_runs = int(await session.scalar(text("SELECT count(*) FROM nt_runs WHERE user_id=:user_id"), {"user_id": user_id}) or 0)
        await session.execute(text("DELETE FROM nt_runs WHERE user_id=:user_id"), {"user_id": user_id})
        await session.commit()
        return {
            "sources": 0,
            "messages": 0,
            "tasks": 0,
            "source_cursors": 0,
            "telegram_watches": 0,
            "app_error_logs": 0,
            "nt_runs": nt_runs,
        }

    messages = int(
        await session.scalar(select(func.count(Message.id)).where(Message.source_id.in_(source_ids)))
        or 0
    )
    tasks = int(
        await session.scalar(select(func.count(Task.id)).where(Task.source_id.in_(source_ids)))
        or 0
    )
    source_cursors = int(
        await session.scalar(select(func.count(SourceCursor.id)).where(SourceCursor.source_id.in_(source_ids)))
        or 0
    )
    telegram_watches = int(
        await session.scalar(select(func.count(TelegramWatch.id)).where(TelegramWatch.source_id.in_(source_ids)))
        or 0
    )
    app_error_logs = int(
        await session.scalar(select(func.count(AppErrorLog.id)).where(AppErrorLog.source_id.in_(source_ids)))
        or 0
    )
    await ensure_nt_runs_table(session)
    nt_runs = int(await session.scalar(text("SELECT count(*) FROM nt_runs WHERE user_id=:user_id"), {"user_id": user_id}) or 0)

    await session.execute(delete(AppErrorLog).where(AppErrorLog.source_id.in_(source_ids)))
    await session.execute(delete(Source).where(Source.id.in_(source_ids)))
    await session.execute(text("DELETE FROM nt_runs WHERE user_id=:user_id"), {"user_id": user_id})
    await session.commit()

    return {
        "sources": len(source_ids),
        "messages": messages,
        "tasks": tasks,
        "source_cursors": source_cursors,
        "telegram_watches": telegram_watches,
        "app_error_logs": app_error_logs,
        "nt_runs": nt_runs,
    }


async def get_total_message_count(session: AsyncSession, user_id: int) -> int:
    source_subq: Select[tuple[int]] = select(Source.id).where(Source.user_id == user_id)
    return int(
        await session.scalar(select(func.count(Message.id)).where(Message.source_id.in_(source_subq))) or 0
    )


async def get_total_task_count(session: AsyncSession, user_id: int) -> int:
    source_subq: Select[tuple[int]] = select(Source.id).where(Source.user_id == user_id)
    return int(await session.scalar(select(func.count(Task.id)).where(Task.source_id.in_(source_subq))) or 0)


async def get_task_status_totals(session: AsyncSession, user_id: int) -> list[tuple[str, int]]:
    source_subq: Select[tuple[int]] = select(Source.id).where(Source.user_id == user_id)
    rows = await session.execute(
        select(Task.status, func.count(Task.id)).where(Task.source_id.in_(source_subq)).group_by(Task.status)
    )
    return [(str(r[0].value), int(r[1])) for r in rows]


async def log_app_error(
    session: AsyncSession,
    service: str,
    error_message: str,
    details: str = "",
    source_id: int | None = None,
) -> None:
    session.add(
        AppErrorLog(
            service=service[:120],
            source_id=source_id,
            error_message=error_message[:4000],
            details=details[:12000],
            created_at=utcnow(),
        )
    )
    await session.commit()


async def get_recent_errors(
    session: AsyncSession,
    limit: int = 20,
) -> list[AppErrorLog]:
    rows = await session.scalars(select(AppErrorLog).order_by(AppErrorLog.created_at.desc()).limit(limit))
    return list(rows)


def chunk_strings(items: Iterable[str], max_chars: int = 12000) -> list[str]:
    chunks: list[str] = []
    buff = ""
    for item in items:
        if len(buff) + len(item) + 1 > max_chars and buff:
            chunks.append(buff)
            buff = item
        else:
            buff = f"{buff}\n{item}" if buff else item
    if buff:
        chunks.append(buff)
    return chunks
