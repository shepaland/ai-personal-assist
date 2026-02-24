#!/usr/bin/env python3
from __future__ import annotations

import argparse
import asyncio
import json
import os
import time
from datetime import datetime, timezone
from typing import Any

import asyncpg


def _truthy(value: str | None) -> bool:
    return (value or "").strip().lower() in {"1", "true", "yes", "on"}


def _coerce_dsn(raw: str) -> str:
    dsn = raw.strip()
    if dsn.startswith("postgresql+asyncpg://"):
        return "postgresql://" + dsn[len("postgresql+asyncpg://") :]
    return dsn


async def _get_user_id(conn: asyncpg.Connection, tg_user_id: int) -> int:
    row = await conn.fetchrow("SELECT id FROM app_users WHERE tg_user_id=$1", tg_user_id)
    if row:
        return int(row["id"])
    row = await conn.fetchrow(
        "INSERT INTO app_users(tg_user_id, enabled, created_at) VALUES($1, true, now()) RETURNING id",
        tg_user_id,
    )
    return int(row["id"])


async def _get_setting(conn: asyncpg.Connection, user_id: int, key: str, default: str) -> str:
    row = await conn.fetchrow("SELECT value FROM app_settings WHERE user_id=$1 AND key=$2", user_id, key)
    return str(row["value"]) if row else default


async def _set_setting(conn: asyncpg.Connection, user_id: int, key: str, value: str) -> None:
    await conn.execute(
        """
        INSERT INTO app_settings(user_id, key, value, updated_at)
        VALUES($1, $2, $3, now())
        ON CONFLICT (user_id, key)
        DO UPDATE SET value=EXCLUDED.value, updated_at=now()
        """,
        user_id,
        key,
        value,
    )


async def _ensure_loadtest_source(conn: asyncpg.Connection, user_id: int) -> int:
    row = await conn.fetchrow(
        "SELECT id FROM sources WHERE user_id=$1 AND type='loadtest'::source_type AND name='Load Test'",
        user_id,
    )
    if row:
        source_id = int(row["id"])
        await conn.execute("UPDATE sources SET enabled=true, updated_at=now() WHERE id=$1", source_id)
        return source_id
    row = await conn.fetchrow(
        """
        INSERT INTO sources(user_id, type, name, enabled, config, created_at, updated_at)
        VALUES($1, 'loadtest'::source_type, 'Load Test', true, '{"kind":"loadtest"}'::jsonb, now(), now())
        RETURNING id
        """,
        user_id,
    )
    return int(row["id"])


async def _push_batch(
    conn: asyncpg.Connection,
    source_id: int,
    count: int,
    seq_start: int,
    run_id: str,
) -> int:
    ts = datetime.now(timezone.utc)
    items: list[tuple[Any, ...]] = []
    for i in range(count):
        idx = seq_start + i
        channel_key = f"loadtest:ch:{idx}"
        ext_id = f"{int(time.time() * 1000)}-{idx}"
        text = f"LOADTEST message #{idx} at {ts.isoformat()}"
        payload = json.dumps({"kind": "loadtest", "source": "agent", "nt_run_id": run_id})
        items.append(
            (
                source_id,
                channel_key,
                "LoadTestChannel",
                ext_id,
                "loadtest_agent",
                ts,
                text,
                payload,
            )
        )
    await conn.executemany(
        """
        INSERT INTO messages(source_id, channel_key, channel_name, external_id, sender, sent_at, text, raw_payload, created_at)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8::jsonb, now())
        ON CONFLICT ON CONSTRAINT uq_message_external DO NOTHING
        """,
        items,
    )
    return len(items)


async def run_agent(dsn: str, superuser_tg_user_id: int, poll: float) -> None:
    conn = await asyncpg.connect(dsn)
    sent_total = 0
    sequence = 0
    try:
        user_id = await _get_user_id(conn, superuser_tg_user_id)
        source_id = await _ensure_loadtest_source(conn, user_id)
        print(f"[agent] connected user_id={user_id} source_id={source_id}")

        while True:
            running = _truthy(await _get_setting(conn, user_id, "nt_running", "false"))
            if not running:
                await asyncio.sleep(poll)
                continue

            duration = int(await _get_setting(conn, user_id, "nt_duration_seconds", "60"))
            rps = int(await _get_setting(conn, user_id, "nt_rps", "10"))
            run_id = (await _get_setting(conn, user_id, "nt_current_run_id", "")).strip()
            if not run_id:
                run_id = f"nt-fallback-{int(time.time())}"
            source_id = await _ensure_loadtest_source(conn, user_id)
            duration = max(1, min(duration, 86400))
            rps = max(1, min(rps, 5000))

            print(f"[agent] start load run_id={run_id} duration={duration}s rps={rps}")
            run_sent = 0
            started = time.monotonic()
            next_tick = started
            while True:
                if not _truthy(await _get_setting(conn, user_id, "nt_running", "false")):
                    print("[agent] stop requested")
                    break
                if time.monotonic() - started >= duration:
                    print("[agent] duration completed")
                    break

                await _push_batch(conn, source_id, rps, sequence, run_id)
                sequence += rps
                sent_total += rps
                run_sent += rps

                next_tick += 1.0
                sleep_for = max(0.0, next_tick - time.monotonic())
                await asyncio.sleep(sleep_for)

            await _set_setting(conn, user_id, "nt_running", "false")
            await _set_setting(conn, user_id, "nt_mode_enabled", "false")
            await _set_setting(conn, user_id, "llm_stub_enabled", "false")
            await _set_setting(conn, user_id, "nt_last_finished_at", datetime.now(timezone.utc).isoformat())
            await _set_setting(conn, user_id, "nt_last_sent_total", str(sent_total))
            await _set_setting(conn, user_id, "nt_last_run_sent_total", str(run_sent))
    finally:
        await conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Load test agent for Personal Assistant")
    parser.add_argument("--database-url", default=os.getenv("DATABASE_URL", os.getenv("DATABASE_DSN", "")))
    parser.add_argument("--superuser-tg-user-id", type=int, default=int(os.getenv("BOT_SUPERUSER_USER_ID", "0")))
    parser.add_argument("--poll-seconds", type=float, default=1.0)
    args = parser.parse_args()

    if not args.database_url:
        raise SystemExit("DATABASE_URL is required")
    if not args.superuser_tg_user_id:
        raise SystemExit("BOT_SUPERUSER_USER_ID / --superuser-tg-user-id is required")

    dsn = _coerce_dsn(args.database_url)
    asyncio.run(run_agent(dsn, args.superuser_tg_user_id, args.poll_seconds))


if __name__ == "__main__":
    main()
