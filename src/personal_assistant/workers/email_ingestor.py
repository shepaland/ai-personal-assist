from __future__ import annotations

import asyncio
import email
import imaplib
import logging
import re
import traceback
from datetime import UTC, datetime
from email.header import decode_header

from ..config import settings
from ..db import SessionLocal
from ..k8s_secrets import K8sSecretStore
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

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("email_ingestor")


def _normalize_encoding(value: str | None) -> str:
    if not value:
        return "utf-8"
    enc = value.strip().lower()
    if enc in {"unknown-8bit", "x-unknown", "unknown"}:
        return "utf-8"
    return enc


def _decode_bytes(data: bytes, encoding: str | None) -> str:
    enc = _normalize_encoding(encoding)
    try:
        return data.decode(enc, errors="ignore")
    except LookupError:
        return data.decode("utf-8", errors="ignore")


def _header_as_text(value: object | None) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return _decode_bytes(value, None)
    return str(value)


def _sanitize_text(value: str) -> str:
    if not value:
        return ""
    if "\x00" in value:
        value = value.replace("\x00", "")
    allowed = sum(1 for ch in value if ch.isprintable() or ch in "\n\r\t")
    if value and (allowed / len(value)) < 0.85:
        return ""
    return value.strip()


def _decode_subject(raw: str | None) -> str:
    if not raw:
        return ""
    parts = decode_header(raw)
    out = []
    for item, encoding in parts:
        if isinstance(item, bytes):
            out.append(_decode_bytes(item, encoding))
        else:
            out.append(item)
    return "".join(out)


def _extract_text(msg: email.message.Message) -> str:
    if msg.is_multipart():
        for part in msg.walk():
            ctype = part.get_content_type()
            disp = str(part.get("Content-Disposition", ""))
            if ctype == "text/plain" and "attachment" not in disp:
                payload = part.get_payload(decode=True)
                if payload:
                    return _sanitize_text(_decode_bytes(payload, part.get_content_charset()))
    payload = msg.get_payload(decode=True)
    if payload:
        return _sanitize_text(_decode_bytes(payload, msg.get_content_charset()))
    return ""


def _connect(secret_name: str) -> imaplib.IMAP4_SSL:
    secret = K8sSecretStore().get_secret(secret_name)
    host = secret["IMAP_HOST"]
    port = int(secret.get("IMAP_PORT", "993"))
    client = imaplib.IMAP4_SSL(host, port)
    client.login(secret["USERNAME"], secret["PASSWORD"])
    return client


def _parse_mailbox_name(raw_mailbox: bytes) -> str:
    line = raw_mailbox.decode("utf-8", errors="ignore")
    # Typical LIST line: (<flags>) "<delimiter>" "<mailbox name>"
    m = re.search(r' "([^"]+)"$', line)
    if m:
        return m.group(1)
    return line.split(' "/" ')[-1].strip('"')


async def process_source(source_id: int, source_name: str, secret_name: str) -> None:
    client = _connect(secret_name)
    status, mailboxes = client.list()
    if status != "OK":
        client.logout()
        return

    for mailbox in mailboxes:
        box = _parse_mailbox_name(mailbox)

        select_status, _ = client.select(f'"{box}"', readonly=True)
        if select_status != "OK":
            continue

        cursor_key = f"email:{box}:last_uid"
        async with SessionLocal() as session:
            last_uid = await get_cursor(session, source_id, cursor_key)
        is_bootstrap = not last_uid
        search_query = "ALL" if is_bootstrap else f"UID {int(last_uid)+1}:*"
        search_status, data = client.uid("SEARCH", None, search_query)
        if search_status != "OK":
            continue

        all_uids = [u for u in data[0].decode().split() if u]
        if not all_uids:
            continue

        # First run optimization: don't backfill full mailbox history.
        # Process only a recent slice and then move cursor to latest UID.
        if is_bootstrap:
            uids = all_uids[-50:]
            max_uid = int(all_uids[-1])
        else:
            uids = all_uids
            max_uid = int(last_uid) if last_uid else 0

        for uid in uids:
            max_uid = max(max_uid, int(uid))
            fetch_status, msg_data = client.uid("FETCH", uid, "(RFC822)")
            if fetch_status != "OK" or not msg_data or not msg_data[0]:
                continue

            raw_email = msg_data[0][1]
            parsed = email.message_from_bytes(raw_email)
            text = _extract_text(parsed)
            if not text:
                continue

            date_hdr = parsed.get("Date")
            sent_at = datetime.now(UTC)
            if date_hdr:
                try:
                    dt = email.utils.parsedate_to_datetime(date_hdr)
                    sent_at = dt if dt.tzinfo else dt.replace(tzinfo=UTC)
                except Exception:
                    pass

            subject = _decode_subject(_header_as_text(parsed.get("Subject")))
            from_hdr = _header_as_text(parsed.get("From"))[:255]
            to_hdr = _header_as_text(parsed.get("To"))
            cc_hdr = _header_as_text(parsed.get("Cc"))

            async with SessionLocal() as session:
                await upsert_message(
                    session,
                    source_id=source_id,
                    channel_key=f"email:{box}",
                    channel_name=f"{source_name}:{box}"[:255],
                    external_id=uid,
                    sender=from_hdr,
                    sent_at=sent_at,
                    text=f"Subject: {subject}\nTo: {to_hdr}\nCc: {cc_hdr}\n\n{text}",
                    raw_payload={
                        "mailbox": box,
                        "uid": uid,
                        "from": from_hdr,
                        "to": to_hdr,
                        "cc": cc_hdr,
                    },
                )

        if max_uid:
            async with SessionLocal() as session:
                await set_cursor(session, source_id, cursor_key, str(max_uid))

    client.logout()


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
                sources = await list_enabled_sources(session, SourceType.email)

            for source in sources:
                secret_name = source.config.get("secret_name", "")
                if not secret_name:
                    continue
                try:
                    await process_source(source.id, source.name, secret_name)
                except Exception as ex:
                    log.exception("source %s failed: %s", source.id, ex)
                    async with SessionLocal() as session:
                        await log_app_error(
                            session,
                            service="email_ingestor",
                            source_id=source.id,
                            error_message=str(ex),
                            details=traceback.format_exc(),
                        )
        except Exception as ex:
            log.exception("loop failed: %s", ex)
            async with SessionLocal() as session:
                await log_app_error(
                    session,
                    service="email_ingestor",
                    error_message=str(ex),
                    details=traceback.format_exc(),
                )

        await asyncio.sleep(await _effective_poll_interval_seconds())


if __name__ == "__main__":
    asyncio.run(run_forever())
