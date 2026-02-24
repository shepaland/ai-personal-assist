from __future__ import annotations

import hashlib
import imaplib
import json
import logging
import socket
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

from aiogram import BaseMiddleware, Bot, Dispatcher, F
from aiogram.exceptions import TelegramBadRequest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, KeyboardButton, Message, ReplyKeyboardMarkup
from telethon import TelegramClient
from telethon.sessions import StringSession

from .config import settings
from .db import SessionLocal
from .k8s_secrets import K8sSecretStore
from .models import SourceType, TaskStatus
from .repos import (
    finalize_nt_run,
    get_latest_task,
    get_message_stats_by_source,
    get_nt_run_stats_by_run_id,
    get_nt_window_stats,
    get_or_create_user,
    get_recent_errors,
    get_setting,
    get_source,
    get_task_for_user,
    get_user,
    get_user_by_tg_user_id,
    list_users,
    get_task_stats_by_source,
    get_task_status_totals,
    get_total_message_count,
    get_total_task_count,
    list_open_tasks_oldest,
    list_nt_runs,
    list_sources,
    cleanup_loadtest_artifacts,
    set_source_enabled_for_user,
    set_user_enabled,
    upsert_telegram_reader_bot,
    update_task_status_for_user,
    upsert_setting,
    upsert_nt_run_started,
    upsert_source,
    log_app_error,
)

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("bot")

bot = Bot(settings.bot_token)
dp = Dispatcher()
secret_store = K8sSecretStore()


class AddEmailWizard(StatesGroup):
    name = State()
    provider = State()
    address = State()
    host = State()
    password = State()


class AddTgSourceWizard(StatesGroup):
    name = State()
    secret = State()


class AddReaderBotWizard(StatesGroup):
    name = State()
    token = State()


class SetContextWizard(StatesGroup):
    hours = State()


class SetPollIntervalWizard(StatesGroup):
    seconds = State()


class ReprocessWizard(StatesGroup):
    hours = State()


class NtSettingsWizard(StatesGroup):
    duration = State()
    rps = State()


class ToggleSourceWizard(StatesGroup):
    source_id = State()


class BrowseOpenTasksWizard(StatesGroup):
    active = State()


def _allowed_user_id(user_id: int | None) -> bool:
    return bool(user_id)


def _superuser_id() -> int:
    return settings.bot_superuser_user_id or settings.bot_allowlist_user_id


def _is_superuser(user_id: int | None) -> bool:
    return bool(user_id and user_id == _superuser_id())


def _allowed_message(message: Message) -> bool:
    return _allowed_user_id(message.from_user.id if message.from_user else None)


def _allowed_callback(callback: CallbackQuery) -> bool:
    return _allowed_user_id(callback.from_user.id if callback.from_user else None)


async def _audit_denied_access(
    action: str,
    actor_tg_user_id: int | None,
    details: dict[str, str | int | bool | None],
) -> None:
    payload = dict(details)
    payload["action"] = action
    payload["actor_tg_user_id"] = actor_tg_user_id
    async with SessionLocal() as session:
        await log_app_error(
            session,
            service="assistant_bot_auth",
            error_message=f"Access denied: {action}",
            details=json.dumps(payload, ensure_ascii=False)[:12000],
            source_id=None,
        )


class AccessMiddleware(BaseMiddleware):
    async def __call__(
        self,
        handler: Callable[[object, dict], Awaitable[object]],
        event: object,
        data: dict,
    ) -> object:
        user = data.get("event_from_user")
        tg_user_id = int(user.id) if user else 0
        if not tg_user_id:
            return await handler(event, data)

        async with SessionLocal() as session:
            app_user = await get_user_by_tg_user_id(session, tg_user_id)
            if not app_user:
                app_user = await get_or_create_user(session, tg_user_id)
            if app_user.enabled:
                return await handler(event, data)

        await _audit_denied_access("user_disabled", tg_user_id, {"event_type": type(event).__name__})
        if isinstance(event, CallbackQuery):
            await event.answer("Ваш доступ к сервису отключен администратором", show_alert=True)
        elif isinstance(event, Message):
            await event.answer("Ваш доступ к сервису отключен администратором")
        return None


def _safe_int(raw: str) -> int | None:
    try:
        return int(raw)
    except Exception:
        return None


def _clean_text(raw: str | None, max_len: int = 255) -> str:
    return (raw or "").strip()[:max_len]


async def _get_superuser_db_user_id() -> int:
    su_tg = _superuser_id()
    async with SessionLocal() as session:
        user = await get_user_by_tg_user_id(session, su_tg)
        if not user:
            user = await get_or_create_user(session, su_tg)
    return user.id


async def _get_nt_state() -> dict[str, str]:
    su_user_id = await _get_superuser_db_user_id()
    async with SessionLocal() as session:
        mode_enabled = await get_setting(session, su_user_id, "nt_mode_enabled", "false")
        return {
            "duration_seconds": await get_setting(session, su_user_id, "nt_duration_seconds", "60"),
            "rps": await get_setting(session, su_user_id, "nt_rps", "10"),
            "running": await get_setting(session, su_user_id, "nt_running", "false"),
            "started_at": await get_setting(session, su_user_id, "nt_started_at", ""),
            "last_finished_at": await get_setting(session, su_user_id, "nt_last_finished_at", ""),
            "last_sent_total": await get_setting(session, su_user_id, "nt_last_sent_total", "0"),
            "current_run_id": await get_setting(session, su_user_id, "nt_current_run_id", ""),
            "sent_total_at_start": await get_setting(session, su_user_id, "nt_sent_total_at_start", "0"),
            "mode_enabled": mode_enabled,
            "llm_stub_enabled": await get_setting(session, su_user_id, "llm_stub_enabled", mode_enabled),
        }


def _is_truthy(raw: str) -> bool:
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _render_nt_status(state: dict[str, str]) -> str:
    running = _is_truthy(state.get("running", "false"))
    stub = _is_truthy(state.get("llm_stub_enabled", "false"))
    started_at = state.get("started_at", "")
    current_run_id = (state.get("current_run_id") or "").strip()
    return (
        "Нагрузочное тестирование\n"
        f"Заглушка LLM: {'ON' if stub else 'OFF'}\n"
        f"Состояние: {'RUNNING' if running else 'IDLE'}\n"
        f"Текущий run_id: {current_run_id or '-'}\n"
        f"Длительность (сек): {state.get('duration_seconds', '60')}\n"
        f"Нагрузка (RPS): {state.get('rps', '10')}\n"
        f"Старт: {started_at or '-'}"
    )


def _parse_iso_dt(raw: str | None) -> datetime | None:
    if not raw:
        return None


async def _safe_edit_text(message: Message, text: str, reply_markup: InlineKeyboardMarkup | None = None) -> None:
    try:
        await message.edit_text(text, reply_markup=reply_markup)
    except TelegramBadRequest as ex:
        if "message is not modified" in str(ex).lower():
            return
        raise


async def _finalize_nt_run_if_needed() -> dict[str, str]:
    su_user_id = await _get_superuser_db_user_id()
    nt_state = await _get_nt_state()
    if _is_truthy(nt_state.get("running", "false")):
        return nt_state

    run_id = (nt_state.get("current_run_id") or "").strip()
    if not run_id:
        if _is_truthy(nt_state.get("mode_enabled", "false")) or _is_truthy(nt_state.get("llm_stub_enabled", "false")):
            async with SessionLocal() as session:
                await upsert_setting(session, su_user_id, "nt_mode_enabled", "false")
                await upsert_setting(session, su_user_id, "llm_stub_enabled", "false")
                sources = await list_sources(session, su_user_id)
                for src in sources:
                    if src.type == SourceType.loadtest and src.enabled:
                        await set_source_enabled_for_user(session, src.id, su_user_id, False)
            return await _get_nt_state()
        return nt_state

    started_at = _parse_iso_dt(nt_state.get("started_at")) or datetime.now(UTC)
    finished_at = _parse_iso_dt(nt_state.get("last_finished_at")) or datetime.now(UTC)
    if finished_at < started_at:
        finished_at = datetime.now(UTC)

    sent_total = _safe_int(nt_state.get("last_sent_total", "0")) or 0
    sent_start = _safe_int(nt_state.get("sent_total_at_start", "0")) or 0
    sent_delta = max(0, sent_total - sent_start)

    async with SessionLocal() as session:
        msg_count, task_count = await get_nt_run_stats_by_run_id(session, su_user_id, run_id)
        if msg_count == 0 and task_count == 0:
            msg_count, task_count = await get_nt_window_stats(session, su_user_id, started_at, finished_at)
        await finalize_nt_run(
            session,
            user_id=su_user_id,
            run_id=run_id,
            started_at=started_at,
            finished_at=finished_at,
            duration_seconds=_safe_int(nt_state.get("duration_seconds", "0")) or 0,
            rps=_safe_int(nt_state.get("rps", "0")) or 0,
            sent_messages=sent_delta,
            db_messages=msg_count,
            db_tasks=task_count,
        )

        await upsert_setting(session, su_user_id, "nt_last_run_id", run_id)
        await upsert_setting(session, su_user_id, "nt_current_run_id", "")
        await upsert_setting(session, su_user_id, "nt_mode_enabled", "false")
        await upsert_setting(session, su_user_id, "llm_stub_enabled", "false")
        sources = await list_sources(session, su_user_id)
        for src in sources:
            if src.type == SourceType.loadtest and src.enabled:
                await set_source_enabled_for_user(session, src.id, su_user_id, False)

    return await _get_nt_state()
    value = raw.strip()
    if not value:
        return None
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(value)
        return dt if dt.tzinfo else dt.replace(tzinfo=UTC)
    except Exception:
        return None


async def _build_nt_status_text(state: dict[str, str]) -> str:
    text = _render_nt_status(state)
    su_user_id = await _get_superuser_db_user_id()
    async with SessionLocal() as session:
        history = await list_nt_runs(session, su_user_id, limit=1)
    if not history:
        return text

    last = history[0]
    report = (
        "\n\nПоследний завершенный НТ\n"
        f"ID: {last.get('run_id', '-')}\n"
        f"Период: {last.get('started_at', '-')} .. {last.get('finished_at', '-')}\n"
        f"Сгенерировано агентом: {last.get('sent_messages', 0)}\n"
        f"Сообщений в БД: {last.get('db_messages', 0)}\n"
        f"Сформировано задач: {last.get('db_tasks', 0)}"
    )
    return text + report


def _main_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="Настройки"), KeyboardButton(text="Задачи")],
            [KeyboardButton(text="Статистика"), KeyboardButton(text="Ошибки")],
            [KeyboardButton(text="Помощь")],
        ],
        resize_keyboard=True,
    )


def _settings_menu(is_superuser: bool = False) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text="Источники", callback_data="settings:sources")],
        [InlineKeyboardButton(text="Параметры системы", callback_data="settings:params")],
    ]
    if is_superuser:
        rows.append([InlineKeyboardButton(text="Пользователи", callback_data="settings:users")])
    rows.append([InlineKeyboardButton(text="Назад", callback_data="main")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _admin_users_menu(users: list[tuple[int, int, bool]]) -> InlineKeyboardMarkup:
    rows = []
    for user_id, tg_user_id, enabled in users:
        state = "ON" if enabled else "OFF"
        rows.append(
            [InlineKeyboardButton(text=f"#{user_id} tg:{tg_user_id} [{state}]", callback_data=f"adm:u:{user_id}")]
        )
    rows.append([InlineKeyboardButton(text="Назад", callback_data="settings")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _admin_user_menu(target_user_id: int, target_tg_user_id: int, enabled: bool) -> InlineKeyboardMarkup:
    svc_action = "off" if enabled else "on"
    svc_text = "Отключить сервис пользователю" if enabled else "Включить сервис пользователю"
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=svc_text, callback_data=f"adm:svc:{target_user_id}:{svc_action}")],
            [InlineKeyboardButton(text="Источники пользователя", callback_data=f"adm:srcs:{target_user_id}")],
            [InlineKeyboardButton(text="Назад к пользователям", callback_data="settings:users")],
        ]
    )


def _admin_sources_menu(target_user_id: int, sources: list[tuple[int, str, str, bool]]) -> InlineKeyboardMarkup:
    rows = []
    for source_id, stype, name, enabled in sources:
        action = "off" if enabled else "on"
        state = "ON" if enabled else "OFF"
        label = f"#{source_id} [{stype}] {name} [{state}]"
        rows.append([InlineKeyboardButton(text=label, callback_data=f"adm:src:{target_user_id}:{source_id}:{action}")])
    rows.append([InlineKeyboardButton(text="Назад к пользователю", callback_data=f"adm:u:{target_user_id}")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _sources_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Добавить Email", callback_data="src:add_email")],
            [InlineKeyboardButton(text="Добавить Telegram source", callback_data="src:add_tg")],
            [InlineKeyboardButton(text="Добавить Telegram reader-бота", callback_data="src:add_tg_reader")],
            [InlineKeyboardButton(text="Список источников", callback_data="src:list")],
            [InlineKeyboardButton(text="Вкл/выкл источник", callback_data="src:toggle")],
            [InlineKeyboardButton(text="Назад", callback_data="settings")],
        ]
    )


def _params_menu(is_superuser: bool = False) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text="Контекст (часы)", callback_data="params:context")],
        [InlineKeyboardButton(text="Переразбор за период", callback_data="params:reprocess")],
    ]
    if is_superuser:
        rows.append([InlineKeyboardButton(text="Интервал опроса (сек)", callback_data="params:poll_interval")])
        rows.append([InlineKeyboardButton(text="Нагрузочное тестирование", callback_data="params:nt")])
    rows.append([InlineKeyboardButton(text="Назад", callback_data="settings")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _nt_menu(running: bool, stub_enabled: bool) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text="Установить длительность (сек)", callback_data="nt:set:duration")],
        [InlineKeyboardButton(text="Установить нагрузку (RPS)", callback_data="nt:set:rps")],
        [
            InlineKeyboardButton(
                text=f"Заглушка LLM: {'ON' if stub_enabled else 'OFF'}",
                callback_data="nt:stub:toggle",
            )
        ],
        [InlineKeyboardButton(text="Очистить следы НТ из БД", callback_data="nt:cleanup")],
        [InlineKeyboardButton(text="История НТ", callback_data="nt:history")],
    ]
    if running:
        rows.append([InlineKeyboardButton(text="Остановить тест", callback_data="nt:stop")])
    else:
        rows.append([InlineKeyboardButton(text="Запустить тест", callback_data="nt:start")])
    rows.append([InlineKeyboardButton(text="Обновить статус", callback_data="params:nt")])
    rows.append([InlineKeyboardButton(text="Назад", callback_data="settings:params")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _tasks_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Открытые задачи (по порядку)", callback_data="tasks:open")],
            [InlineKeyboardButton(text="Последняя задача", callback_data="tasks:latest")],
            [InlineKeyboardButton(text="Статусы задач", callback_data="tasks:statuses")],
            [InlineKeyboardButton(text="Назад", callback_data="main")],
        ]
    )


def _provider_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Gmail", callback_data="email:provider:gmail")],
            [InlineKeyboardButton(text="Mail.ru", callback_data="email:provider:mailru")],
            [InlineKeyboardButton(text="Yandex", callback_data="email:provider:yandex")],
            [InlineKeyboardButton(text="Отмена", callback_data="cancel")],
        ]
    )


def _source_toggle_menu(source_ids: list[int]) -> InlineKeyboardMarkup:
    rows = [[InlineKeyboardButton(text=f"Source #{sid}", callback_data=f"src:pick:{sid}")] for sid in source_ids]
    rows.append([InlineKeyboardButton(text="Отмена", callback_data="cancel")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _source_toggle_action_menu(source_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="Включить", callback_data=f"src:set:{source_id}:on")],
            [InlineKeyboardButton(text="Выключить", callback_data=f"src:set:{source_id}:off")],
            [InlineKeyboardButton(text="Назад", callback_data="src:toggle")],
        ]
    )


def _task_card_controls(task_id: int, has_prev: bool, has_next: bool) -> InlineKeyboardMarkup:
    rows = [
        [
            InlineKeyboardButton(text="new", callback_data=f"task:set:{task_id}:new"),
            InlineKeyboardButton(text="in_progress", callback_data=f"task:set:{task_id}:in_progress"),
        ],
        [
            InlineKeyboardButton(text="done", callback_data=f"task:set:{task_id}:done"),
            InlineKeyboardButton(text="canceled", callback_data=f"task:set:{task_id}:canceled"),
        ],
    ]
    nav: list[InlineKeyboardButton] = []
    if has_prev:
        nav.append(InlineKeyboardButton(text="< Предыдущая", callback_data="tasks:nav:prev"))
    if has_next:
        nav.append(InlineKeyboardButton(text="Следующая >", callback_data="tasks:nav:next"))
    if nav:
        rows.append(nav)
    rows.append([InlineKeyboardButton(text="К меню задач", callback_data="tasks")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _validate_imap_credentials(imap_host: str, address: str, password: str) -> tuple[bool, str]:
    try:
        socket.setdefaulttimeout(15)
        client = imaplib.IMAP4_SSL(imap_host, 993)
        try:
            client.login(address, password)
            return True, "OK"
        finally:
            try:
                client.logout()
            except Exception:
                pass
    except imaplib.IMAP4.error as ex:
        msg = str(ex)
        if "AUTHENTICATIONFAILED" in msg and "gmail" in imap_host.lower():
            return (
                False,
                "Gmail отклонил логин. Для Gmail нужен App Password (16 символов), а не обычный пароль.",
            )
        return False, "Ошибка аутентификации IMAP"
    except Exception:
        return False, "Ошибка соединения с IMAP"


async def _validate_reader_bot_token(token: str) -> tuple[bool, str, dict[str, str]]:
    test_bot = Bot(token=token)
    try:
        me = await test_bot.get_me()
        return True, "OK", {"bot_id": str(me.id), "bot_username": (me.username or "").lower()}
    except Exception:
        return False, "BOT_TOKEN невалиден или Bot API недоступен", {}
    finally:
        await test_bot.session.close()


def _task_text(task, pos: int | None = None, total: int | None = None) -> str:
    prefix = f"[{pos}/{total}]\n" if pos and total else ""
    uncertain = "Да" if task.uncertain else "Нет"
    return (
        f"{prefix}Задача #{task.id}\n"
        f"Статус: {task.status.value}\n"
        f"Источник ID: {task.source_id}\n"
        f"Канал: {task.channel_key}\n"
        f"Адресация: {task.call_target.value} ({task.target_confidence}%)\n"
        f"Неуверенная: {uncertain}\n"
        f"Заголовок: {task.title}\n\n"
        f"Описание:\n{task.description[:3000]}"
    )


@dp.message(F.text == "/start")
async def cmd_start(message: Message, state: FSMContext) -> None:
    if not _allowed_message(message):
        return
    await state.clear()
    async with SessionLocal() as session:
        await get_or_create_user(session, message.from_user.id)
    await message.answer("Главное меню", reply_markup=_main_keyboard())


@dp.message(F.text == "Помощь")
async def help_text(message: Message) -> None:
    if not _allowed_message(message):
        return
    await message.answer(
        "Разделы:\n"
        "• Настройки: источники и параметры работы\n"
        "• Задачи: просмотр/смена статуса\n"
        "• Статистика: сообщения и задачи по источникам\n"
        "• Ошибки: последние ошибки приложения"
    )


@dp.message(F.text == "Настройки")
async def open_settings(message: Message) -> None:
    if not _allowed_message(message):
        return
    await message.answer("Настройки", reply_markup=_settings_menu(_is_superuser(message.from_user.id if message.from_user else None)))


@dp.message(F.text == "Задачи")
async def open_tasks(message: Message) -> None:
    if not _allowed_message(message):
        return
    await message.answer("Управление задачами", reply_markup=_tasks_menu())


@dp.message(F.text == "Статистика")
async def stats_message(message: Message) -> None:
    if not _allowed_message(message):
        return
    await _show_stats(message)


@dp.message(F.text == "Ошибки")
async def errors_message(message: Message) -> None:
    if not _allowed_message(message):
        return
    await _show_errors(message)


@dp.callback_query(F.data == "main")
async def cb_main(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    await callback.message.answer("Главное меню", reply_markup=_main_keyboard())
    await callback.answer()


@dp.callback_query(F.data == "settings")
async def cb_settings(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    await callback.message.edit_text(
        "Настройки",
        reply_markup=_settings_menu(_is_superuser(callback.from_user.id if callback.from_user else None)),
    )
    await callback.answer()


@dp.callback_query(F.data == "settings:users")
async def cb_admin_users(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    if not _is_superuser(callback.from_user.id if callback.from_user else None):
        await _audit_denied_access(
            "settings_users",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data},
        )
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    async with SessionLocal() as session:
        users = await list_users(session)
    payload = [(u.id, u.tg_user_id, u.enabled) for u in users]
    await callback.message.edit_text("Пользователи сервиса", reply_markup=_admin_users_menu(payload))
    await callback.answer()


@dp.callback_query(F.data.startswith("adm:u:"))
async def cb_admin_user_open(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    if not _is_superuser(callback.from_user.id if callback.from_user else None):
        await _audit_denied_access(
            "admin_user_open",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data},
        )
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    target_user_id = _safe_int(callback.data.split(":")[2])
    if target_user_id is None:
        await _audit_denied_access(
            "admin_user_open_invalid_payload",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data},
        )
        await callback.answer("Некорректный запрос", show_alert=True)
        return
    async with SessionLocal() as session:
        user = await get_user(session, target_user_id)
    if not user:
        await callback.answer("Пользователь не найден", show_alert=True)
        return
    state = "включен" if user.enabled else "выключен"
    text = f"Пользователь #{user.id}\nTelegram ID: {user.tg_user_id}\nСервис: {state}"
    await callback.message.edit_text(text, reply_markup=_admin_user_menu(user.id, user.tg_user_id, user.enabled))
    await callback.answer()


@dp.callback_query(F.data.startswith("adm:svc:"))
async def cb_admin_user_service_toggle(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    if not _is_superuser(callback.from_user.id if callback.from_user else None):
        await _audit_denied_access(
            "admin_user_service_toggle",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data},
        )
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    _, _, user_id_s, mode = callback.data.split(":")
    user_id = _safe_int(user_id_s)
    if user_id is None:
        await _audit_denied_access(
            "admin_user_service_invalid_payload",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data},
        )
        await callback.answer("Некорректный запрос", show_alert=True)
        return
    enabled = mode == "on"
    async with SessionLocal() as session:
        ok = await set_user_enabled(session, user_id, enabled)
    if not ok:
        await callback.answer("Пользователь не найден", show_alert=True)
        return
    await cb_admin_user_open(callback)


@dp.callback_query(F.data.startswith("adm:srcs:"))
async def cb_admin_user_sources(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    if not _is_superuser(callback.from_user.id if callback.from_user else None):
        await _audit_denied_access(
            "admin_user_sources",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data},
        )
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    target_user_id = _safe_int(callback.data.split(":")[2])
    if target_user_id is None:
        await _audit_denied_access(
            "admin_user_sources_invalid_payload",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data},
        )
        await callback.answer("Некорректный запрос", show_alert=True)
        return
    async with SessionLocal() as session:
        rows = await list_sources(session, target_user_id)
    sources = [(s.id, s.type.value, s.name, s.enabled) for s in rows]
    await callback.message.edit_text(
        f"Источники пользователя #{target_user_id}",
        reply_markup=_admin_sources_menu(target_user_id, sources),
    )
    await callback.answer()


@dp.callback_query(F.data.startswith("adm:src:"))
async def cb_admin_source_toggle(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    if not _is_superuser(callback.from_user.id if callback.from_user else None):
        await _audit_denied_access(
            "admin_source_toggle",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data},
        )
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    _, _, user_id_s, source_id_s, mode = callback.data.split(":")
    user_id = _safe_int(user_id_s)
    source_id = _safe_int(source_id_s)
    if user_id is None or source_id is None:
        await _audit_denied_access(
            "admin_source_toggle_invalid_payload",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data},
        )
        await callback.answer("Некорректный запрос", show_alert=True)
        return
    enabled = mode == "on"
    async with SessionLocal() as session:
        ok = await set_source_enabled_for_user(session, source_id, user_id, enabled)
    if not ok:
        await _audit_denied_access(
            "admin_source_toggle_mismatch",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data, "target_user_id": user_id, "source_id": source_id},
        )
        await callback.answer("Источник не найден у пользователя", show_alert=True)
        return
    await cb_admin_user_sources(callback)


@dp.callback_query(F.data == "settings:sources")
async def cb_sources(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    await callback.message.edit_text("Настройки источников", reply_markup=_sources_menu())
    await callback.answer()


@dp.callback_query(F.data == "settings:params")
async def cb_params(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    await callback.message.edit_text(
        "Параметры системы",
        reply_markup=_params_menu(_is_superuser(callback.from_user.id if callback.from_user else None)),
    )
    await callback.answer()


@dp.callback_query(F.data == "tasks")
async def cb_tasks(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    await callback.message.edit_text("Управление задачами", reply_markup=_tasks_menu())
    await callback.answer()


@dp.callback_query(F.data == "src:list")
async def cb_source_list(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    async with SessionLocal() as session:
        user = await get_or_create_user(session, callback.from_user.id)
        rows = await list_sources(session, user.id)
    if not rows:
        text = "Источников нет"
    else:
        text = "\n".join([f"#{s.id} [{s.type.value}] {s.name} enabled={s.enabled}" for s in rows])
    await callback.message.edit_text(text, reply_markup=_sources_menu())
    await callback.answer()


@dp.callback_query(F.data == "src:toggle")
async def cb_source_toggle_start(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    async with SessionLocal() as session:
        user = await get_or_create_user(session, callback.from_user.id)
        rows = await list_sources(session, user.id)
    if not rows:
        await callback.answer("Нет источников", show_alert=True)
        return
    await state.set_state(ToggleSourceWizard.source_id)
    await callback.message.edit_text(
        "Выберите источник для изменения состояния", reply_markup=_source_toggle_menu([r.id for r in rows])
    )
    await callback.answer()


@dp.callback_query(ToggleSourceWizard.source_id, F.data.startswith("src:pick:"))
async def cb_source_toggle_pick(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    source_id = _safe_int(callback.data.split(":")[-1])
    if source_id is None:
        await _audit_denied_access(
            "source_toggle_pick_invalid_payload",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data},
        )
        await callback.answer("Некорректный запрос", show_alert=True)
        return
    await state.update_data(source_id=source_id)
    await callback.message.edit_text(
        f"Источник #{source_id}. Что сделать?", reply_markup=_source_toggle_action_menu(source_id)
    )
    await callback.answer()


@dp.callback_query(F.data.startswith("src:set:"))
async def cb_source_toggle_apply(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    _, _, source_id_s, mode = callback.data.split(":")
    source_id = _safe_int(source_id_s)
    if source_id is None:
        await _audit_denied_access(
            "source_toggle_invalid_payload",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data},
        )
        await callback.answer("Некорректный запрос", show_alert=True)
        return
    enabled = mode == "on"
    async with SessionLocal() as session:
        user = await get_or_create_user(session, callback.from_user.id)
        ok = await set_source_enabled_for_user(session, source_id, user.id, enabled)
    if not ok:
        await _audit_denied_access(
            "source_toggle_forbidden",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data, "source_id": source_id},
        )
        await callback.answer("Источник недоступен", show_alert=True)
        return
    await state.clear()
    await callback.message.edit_text("Статус источника обновлен", reply_markup=_sources_menu())
    await callback.answer()


@dp.callback_query(F.data == "src:add_tg")
async def cb_add_tg_start(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    await state.set_state(AddTgSourceWizard.name)
    await callback.message.answer("Введите имя Telegram source")
    await callback.answer()


@dp.message(AddTgSourceWizard.name)
async def add_tg_name(message: Message, state: FSMContext) -> None:
    if not _allowed_message(message):
        return
    name = _clean_text(message.text)
    if not name:
        await message.answer("Имя источника не должно быть пустым")
        return
    await state.update_data(name=name)
    await state.set_state(AddTgSourceWizard.secret)
    await message.answer("Введите имя Kubernetes Secret с API_ID/API_HASH/SESSION_STRING")


@dp.message(AddTgSourceWizard.secret)
async def add_tg_secret(message: Message, state: FSMContext) -> None:
    if not _allowed_message(message):
        return
    data = await state.get_data()
    name = data.get("name", "Telegram")
    secret_name = _clean_text(message.text)
    if not secret_name:
        await message.answer("Имя секрета не должно быть пустым")
        return
    async with SessionLocal() as session:
        user = await get_or_create_user(session, message.from_user.id)
        source = await upsert_source(
            session,
            user.id,
            SourceType.telegram,
            name,
            {"secret_name": secret_name},
            enabled=True,
        )
    await state.clear()
    await message.answer(f"Telegram source сохранен: id={source.id}", reply_markup=_main_keyboard())


@dp.callback_query(F.data == "src:add_tg_reader")
async def cb_add_tg_reader_start(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    await state.set_state(AddReaderBotWizard.name)
    await callback.message.answer("Введите имя источника Telegram reader-бота")
    await callback.answer()


@dp.message(AddReaderBotWizard.name)
async def add_tg_reader_name(message: Message, state: FSMContext) -> None:
    if not _allowed_message(message):
        return
    name = _clean_text(message.text)
    if not name:
        await message.answer("Имя источника не должно быть пустым")
        return
    await state.update_data(name=name)
    await state.set_state(AddReaderBotWizard.token)
    await message.answer("Введите BOT_TOKEN reader-бота")


@dp.message(AddReaderBotWizard.token)
async def add_tg_reader_token(message: Message, state: FSMContext) -> None:
    if not _allowed_message(message):
        return
    data = await state.get_data()
    name = data.get("name", "Telegram Reader")
    token = _clean_text(message.text, max_len=512)
    if not token:
        await message.answer("BOT_TOKEN не должен быть пустым")
        return

    ok, reason, info = await _validate_reader_bot_token(token)
    if not ok:
        await message.answer(f"Токен невалиден: {reason}")
        return

    bot_id = _safe_int(info.get("bot_id", ""))
    if bot_id is None:
        await message.answer("Не удалось получить идентификатор бота")
        return
    bot_username = info["bot_username"]
    digest = hashlib.sha1(token.encode("utf-8")).hexdigest()[:12]
    secret_name = f"tg-reader-{bot_id}-{digest}"
    secret_store.put_secret(secret_name, {"BOT_TOKEN": token})

    async with SessionLocal() as session:
        user = await get_or_create_user(session, message.from_user.id)
        source = await upsert_source(
            session,
            user.id,
            SourceType.telegram_reader,
            name,
            {
                "secret_name": secret_name,
                "bot_id": bot_id,
                "bot_username": bot_username,
            },
            enabled=True,
        )
        await upsert_telegram_reader_bot(
            session=session,
            source_id=source.id,
            secret_name=secret_name,
            bot_id=bot_id,
            bot_username=bot_username,
        )

    await state.clear()
    await message.answer(
        f"Telegram reader-бот сохранен: id={source.id}, @{bot_username or 'unknown'}",
        reply_markup=_main_keyboard(),
    )


@dp.callback_query(F.data == "src:add_email")
async def cb_add_email_start(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    await state.set_state(AddEmailWizard.name)
    await callback.message.answer("Введите имя источника email (пример: Gmail)")
    await callback.answer()


@dp.message(AddEmailWizard.name)
async def add_email_name(message: Message, state: FSMContext) -> None:
    if not _allowed_message(message):
        return
    name = _clean_text(message.text)
    if not name:
        await message.answer("Имя источника не должно быть пустым")
        return
    await state.update_data(name=name)
    await state.set_state(AddEmailWizard.provider)
    await message.answer("Выберите провайдера", reply_markup=_provider_menu())


@dp.callback_query(AddEmailWizard.provider, F.data.startswith("email:provider:"))
async def add_email_provider(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    provider = callback.data.split(":")[-1]
    await state.update_data(provider=provider)
    await state.set_state(AddEmailWizard.address)
    await callback.message.answer("Введите email адрес (логин)")
    await callback.answer()


@dp.message(AddEmailWizard.address)
async def add_email_address(message: Message, state: FSMContext) -> None:
    if not _allowed_message(message):
        return
    address = _clean_text(message.text)
    if not address:
        await message.answer("Email адрес не должен быть пустым")
        return
    await state.update_data(address=address)
    await state.set_state(AddEmailWizard.host)
    await message.answer("Введите IMAP host (пример: imap.gmail.com)")


@dp.message(AddEmailWizard.host)
async def add_email_host(message: Message, state: FSMContext) -> None:
    if not _allowed_message(message):
        return
    host = _clean_text(message.text)
    if not host:
        await message.answer("IMAP host не должен быть пустым")
        return
    await state.update_data(host=host)
    await state.set_state(AddEmailWizard.password)
    await message.answer("Введите пароль (для Gmail: App Password)")


@dp.message(AddEmailWizard.password)
async def add_email_password(message: Message, state: FSMContext) -> None:
    if not _allowed_message(message):
        return
    data = await state.get_data()
    name = data["name"]
    provider = data["provider"]
    address = data["address"]
    imap_host = data["host"]
    password = _clean_text(message.text, max_len=512)
    if not password:
        await message.answer("Пароль не должен быть пустым")
        return

    ok, reason = _validate_imap_credentials(imap_host, address, password)
    if not ok:
        await message.answer(f"Не удалось подключиться к IMAP: {reason}")
        return

    digest = hashlib.sha1(address.encode("utf-8")).hexdigest()[:12]
    secret_name = f"mail-{provider}-{digest}"
    secret_store.put_secret(
        secret_name,
        {
            "USERNAME": address,
            "PASSWORD": password,
            "IMAP_HOST": imap_host,
            "IMAP_PORT": "993",
            "IMAP_SSL": "true",
        },
    )

    async with SessionLocal() as session:
        user = await get_or_create_user(session, message.from_user.id)
        source = await upsert_source(
            session,
            user.id,
            SourceType.email,
            name,
            {
                "provider": provider,
                "address": address,
                "secret_name": secret_name,
            },
            enabled=True,
        )

    await state.clear()
    await message.answer(f"Email source сохранен: id={source.id}", reply_markup=_main_keyboard())


@dp.callback_query(F.data == "params:context")
async def cb_context_start(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    await state.set_state(SetContextWizard.hours)
    await callback.message.answer("Введите окно контекста в часах (например, 24)")
    await callback.answer()


@dp.message(SetContextWizard.hours)
async def cb_context_apply(message: Message, state: FSMContext) -> None:
    if not _allowed_message(message):
        return
    hours = _safe_int((message.text or "").strip())
    if hours is None or hours < 1 or hours > 720:
        await message.answer("Введите число часов от 1 до 720")
        return
    async with SessionLocal() as session:
        user = await get_or_create_user(session, message.from_user.id)
        await upsert_setting(session, user.id, "context_hours", str(hours))
    await state.clear()
    await message.answer("Параметр контекста обновлен", reply_markup=_main_keyboard())


@dp.callback_query(F.data == "params:reprocess")
async def cb_reprocess_start(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    await state.set_state(ReprocessWizard.hours)
    await callback.message.answer("Введите период переразбора в часах")
    await callback.answer()


@dp.callback_query(F.data == "params:poll_interval")
async def cb_poll_interval_start(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    actor = callback.from_user.id if callback.from_user else None
    if not _is_superuser(actor):
        await _audit_denied_access("poll_interval_forbidden", actor, {"callback": callback.data})
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    su_user_id = await _get_superuser_db_user_id()
    async with SessionLocal() as session:
        current = await get_setting(session, su_user_id, "poll_interval_seconds", str(settings.poll_interval_seconds))
    await state.set_state(SetPollIntervalWizard.seconds)
    await callback.message.answer(
        f"Текущий интервал: {current} сек.\nВведите новый интервал в секундах (5..3600)"
    )
    await callback.answer()


@dp.message(SetPollIntervalWizard.seconds)
async def cb_poll_interval_apply(message: Message, state: FSMContext) -> None:
    if not _allowed_message(message):
        return
    actor = message.from_user.id if message.from_user else None
    if not _is_superuser(actor):
        await _audit_denied_access("poll_interval_forbidden", actor, {"message": "SetPollIntervalWizard.seconds"})
        return
    seconds = _safe_int((message.text or "").strip())
    if seconds is None or seconds < 5 or seconds > 3600:
        await message.answer("Введите число секунд от 5 до 3600")
        return
    su_user_id = await _get_superuser_db_user_id()
    async with SessionLocal() as session:
        await upsert_setting(session, su_user_id, "poll_interval_seconds", str(seconds))
    await state.clear()
    await message.answer(f"Интервал опроса обновлен: {seconds} сек", reply_markup=_main_keyboard())


@dp.message(ReprocessWizard.hours)
async def cb_reprocess_apply(message: Message, state: FSMContext) -> None:
    if not _allowed_message(message):
        return
    hours = _safe_int((message.text or "").strip())
    if hours is None or hours < 1 or hours > 720:
        await message.answer("Введите число часов от 1 до 720")
        return
    async with SessionLocal() as session:
        user = await get_or_create_user(session, message.from_user.id)
        await upsert_setting(session, user.id, "force_reprocess_after", datetime.now(UTC).isoformat())
        await upsert_setting(session, user.id, "force_reprocess_hours", str(hours))
    await state.clear()
    await message.answer("Переразбор поставлен в очередь", reply_markup=_main_keyboard())


@dp.callback_query(F.data == "params:nt")
async def cb_nt_menu(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    actor = callback.from_user.id if callback.from_user else None
    if not _is_superuser(actor):
        await _audit_denied_access("nt_menu_forbidden", actor, {"callback": callback.data})
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    nt_state = await _finalize_nt_run_if_needed()
    running = _is_truthy(nt_state["running"])
    stub_enabled = _is_truthy(nt_state["llm_stub_enabled"])
    await _safe_edit_text(callback.message, await _build_nt_status_text(nt_state), reply_markup=_nt_menu(running, stub_enabled))
    await callback.answer()


@dp.callback_query(F.data == "nt:set:duration")
async def cb_nt_set_duration_start(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    actor = callback.from_user.id if callback.from_user else None
    if not _is_superuser(actor):
        await _audit_denied_access("nt_set_duration_forbidden", actor, {"callback": callback.data})
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    await state.set_state(NtSettingsWizard.duration)
    await callback.message.answer("Введите длительность НТ в секундах (10..86400)")
    await callback.answer()


@dp.message(NtSettingsWizard.duration)
async def cb_nt_set_duration_apply(message: Message, state: FSMContext) -> None:
    if not _allowed_message(message):
        return
    actor = message.from_user.id if message.from_user else None
    if not _is_superuser(actor):
        await _audit_denied_access("nt_set_duration_forbidden", actor, {"message": "NtSettingsWizard.duration"})
        return
    value = _safe_int((message.text or "").strip())
    if value is None or value < 10 or value > 86400:
        await message.answer("Введите значение от 10 до 86400 секунд")
        return
    su_user_id = await _get_superuser_db_user_id()
    async with SessionLocal() as session:
        await upsert_setting(session, su_user_id, "nt_duration_seconds", str(value))
    await state.clear()
    nt_state = await _get_nt_state()
    await message.answer(
        await _build_nt_status_text(nt_state),
        reply_markup=_nt_menu(_is_truthy(nt_state["running"]), _is_truthy(nt_state["llm_stub_enabled"])),
    )


@dp.callback_query(F.data == "nt:set:rps")
async def cb_nt_set_rps_start(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    actor = callback.from_user.id if callback.from_user else None
    if not _is_superuser(actor):
        await _audit_denied_access("nt_set_rps_forbidden", actor, {"callback": callback.data})
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    await state.set_state(NtSettingsWizard.rps)
    await callback.message.answer("Введите нагрузку НТ в запросах/сек (1..5000)")
    await callback.answer()


@dp.message(NtSettingsWizard.rps)
async def cb_nt_set_rps_apply(message: Message, state: FSMContext) -> None:
    if not _allowed_message(message):
        return
    actor = message.from_user.id if message.from_user else None
    if not _is_superuser(actor):
        await _audit_denied_access("nt_set_rps_forbidden", actor, {"message": "NtSettingsWizard.rps"})
        return
    value = _safe_int((message.text or "").strip())
    if value is None or value < 1 or value > 5000:
        await message.answer("Введите значение RPS от 1 до 5000")
        return
    su_user_id = await _get_superuser_db_user_id()
    async with SessionLocal() as session:
        await upsert_setting(session, su_user_id, "nt_rps", str(value))
    await state.clear()
    nt_state = await _get_nt_state()
    await message.answer(
        await _build_nt_status_text(nt_state),
        reply_markup=_nt_menu(_is_truthy(nt_state["running"]), _is_truthy(nt_state["llm_stub_enabled"])),
    )


@dp.callback_query(F.data == "nt:stub:toggle")
async def cb_nt_stub_toggle(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    actor = callback.from_user.id if callback.from_user else None
    if not _is_superuser(actor):
        await _audit_denied_access("nt_stub_toggle_forbidden", actor, {"callback": callback.data})
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    su_user_id = await _get_superuser_db_user_id()
    async with SessionLocal() as session:
        current = await get_setting(session, su_user_id, "llm_stub_enabled", "false")
        next_value = "false" if _is_truthy(current) else "true"
        await upsert_setting(session, su_user_id, "llm_stub_enabled", next_value)
    nt_state = await _finalize_nt_run_if_needed()
    await _safe_edit_text(
        callback.message,
        await _build_nt_status_text(nt_state),
        reply_markup=_nt_menu(_is_truthy(nt_state["running"]), _is_truthy(nt_state["llm_stub_enabled"])),
    )
    await callback.answer("Статус заглушки обновлен")


@dp.callback_query(F.data == "nt:cleanup")
async def cb_nt_cleanup(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    actor = callback.from_user.id if callback.from_user else None
    if not _is_superuser(actor):
        await _audit_denied_access("nt_cleanup_forbidden", actor, {"callback": callback.data})
        await callback.answer("Недостаточно прав", show_alert=True)
        return

    su_user_id = await _get_superuser_db_user_id()
    deleted: dict[str, Any]
    async with SessionLocal() as session:
        deleted = await cleanup_loadtest_artifacts(session, su_user_id)
        await upsert_setting(session, su_user_id, "nt_running", "false")
        await upsert_setting(session, su_user_id, "nt_mode_enabled", "false")
        await upsert_setting(session, su_user_id, "llm_stub_enabled", "false")
        await upsert_setting(session, su_user_id, "nt_current_run_id", "")
        await upsert_setting(session, su_user_id, "nt_last_run_id", "")
        await upsert_setting(session, su_user_id, "nt_sent_total_at_start", "0")
        await upsert_setting(session, su_user_id, "nt_started_at", "")
        await upsert_setting(session, su_user_id, "nt_last_finished_at", "")
        await upsert_setting(session, su_user_id, "nt_last_sent_total", "0")

    total = sum(int(v) for v in deleted.values())
    summary = (
        "Очистка артефактов НТ завершена\n"
        f"sources: {deleted['sources']}\n"
        f"messages: {deleted['messages']}\n"
        f"tasks: {deleted['tasks']}\n"
        f"source_cursors: {deleted['source_cursors']}\n"
        f"telegram_watches: {deleted['telegram_watches']}\n"
        f"app_error_logs: {deleted['app_error_logs']}\n"
        f"nt_runs: {deleted['nt_runs']}\n"
        f"Итого удалено строк: {total}"
    )
    nt_state = await _finalize_nt_run_if_needed()
    await _safe_edit_text(callback.message, summary)
    await callback.message.answer(
        await _build_nt_status_text(nt_state),
        reply_markup=_nt_menu(_is_truthy(nt_state["running"]), _is_truthy(nt_state["llm_stub_enabled"])),
    )
    await callback.answer("Очистка завершена")


@dp.callback_query(F.data == "nt:history")
async def cb_nt_history(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    actor = callback.from_user.id if callback.from_user else None
    if not _is_superuser(actor):
        await _audit_denied_access("nt_history_forbidden", actor, {"callback": callback.data})
        await callback.answer("Недостаточно прав", show_alert=True)
        return

    nt_state = await _finalize_nt_run_if_needed()
    su_user_id = await _get_superuser_db_user_id()
    async with SessionLocal() as session:
        history = await list_nt_runs(session, su_user_id, limit=10)
    if not history:
        text = "История НТ пуста"
    else:
        lines = ["История НТ (последние 10):"]
        for row in history[:10]:
            lines.append(
                f"{row.get('run_id', '-')}: {row.get('status', '-')}, "
                f"RPS={row.get('rps', 0)}, "
                f"msg={row.get('db_messages', 0)}, tasks={row.get('db_tasks', 0)}"
            )
        text = "\n".join(lines)
    await callback.message.answer(text, reply_markup=_nt_menu(_is_truthy(nt_state["running"]), _is_truthy(nt_state["llm_stub_enabled"])))
    await callback.answer()


@dp.callback_query(F.data == "nt:start")
async def cb_nt_start(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    actor = callback.from_user.id if callback.from_user else None
    if not _is_superuser(actor):
        await _audit_denied_access("nt_start_forbidden", actor, {"callback": callback.data})
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    su_user_id = await _get_superuser_db_user_id()
    now = datetime.now(UTC).isoformat()
    run_id = f"nt-{datetime.now(UTC).strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"
    async with SessionLocal() as session:
        sent_total_before = await get_setting(session, su_user_id, "nt_last_sent_total", "0")
        duration_seconds = _safe_int(await get_setting(session, su_user_id, "nt_duration_seconds", "60")) or 60
        rps = _safe_int(await get_setting(session, su_user_id, "nt_rps", "10")) or 10
        await upsert_source(
            session,
            su_user_id,
            SourceType.loadtest,
            "Load Test",
            {"kind": "loadtest", "nt_run_id": run_id},
            enabled=True,
        )
        await upsert_setting(session, su_user_id, "nt_mode_enabled", "true")
        await upsert_setting(session, su_user_id, "llm_stub_enabled", "true")
        await upsert_setting(session, su_user_id, "nt_running", "true")
        await upsert_setting(session, su_user_id, "nt_started_at", now)
        await upsert_setting(session, su_user_id, "nt_current_run_id", run_id)
        await upsert_setting(session, su_user_id, "nt_sent_total_at_start", sent_total_before)
        await upsert_nt_run_started(
            session,
            user_id=su_user_id,
            run_id=run_id,
            started_at=_parse_iso_dt(now) or datetime.now(UTC),
            duration_seconds=duration_seconds,
            rps=rps,
        )
    nt_state = await _get_nt_state()
    await _safe_edit_text(callback.message, await _build_nt_status_text(nt_state), reply_markup=_nt_menu(True, True))
    await callback.answer(f"НТ запущен: {run_id}")


@dp.callback_query(F.data == "nt:stop")
async def cb_nt_stop(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    actor = callback.from_user.id if callback.from_user else None
    if not _is_superuser(actor):
        await _audit_denied_access("nt_stop_forbidden", actor, {"callback": callback.data})
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    su_user_id = await _get_superuser_db_user_id()
    now = datetime.now(UTC).isoformat()
    async with SessionLocal() as session:
        await upsert_setting(session, su_user_id, "nt_running", "false")
        await upsert_setting(session, su_user_id, "nt_last_finished_at", now)
    nt_state = await _finalize_nt_run_if_needed()
    await _safe_edit_text(callback.message, await _build_nt_status_text(nt_state), reply_markup=_nt_menu(False, _is_truthy(nt_state["llm_stub_enabled"])))
    await callback.answer("НТ остановлен")


async def _render_open_task(callback_or_message, state: FSMContext) -> None:
    data = await state.get_data()
    task_ids: list[int] = data.get("task_ids", [])
    idx = int(data.get("task_idx", 0))
    if not task_ids:
        if isinstance(callback_or_message, CallbackQuery):
            await callback_or_message.message.edit_text("Открытых задач нет", reply_markup=_tasks_menu())
        else:
            await callback_or_message.answer("Открытых задач нет")
        return

    task_id = task_ids[idx]
    async with SessionLocal() as session:
        actor_tg_user_id = callback_or_message.from_user.id if callback_or_message.from_user else 0
        user = await get_or_create_user(session, actor_tg_user_id)
        task = await get_task_for_user(session, task_id, user.id)
    if not task:
        return

    text = _task_text(task, pos=idx + 1, total=len(task_ids))
    kb = _task_card_controls(task.id, has_prev=idx > 0, has_next=idx < len(task_ids) - 1)
    if isinstance(callback_or_message, CallbackQuery):
        await callback_or_message.message.edit_text(text, reply_markup=kb)
    else:
        await callback_or_message.answer(text, reply_markup=kb)


@dp.callback_query(F.data == "tasks:open")
async def cb_tasks_open(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    async with SessionLocal() as session:
        user = await get_or_create_user(session, callback.from_user.id)
        rows = await list_open_tasks_oldest(session, user.id)
    if not rows:
        await callback.message.edit_text("Открытых задач нет", reply_markup=_tasks_menu())
        await callback.answer()
        return

    await state.set_state(BrowseOpenTasksWizard.active)
    await state.update_data(task_ids=[r.id for r in rows], task_idx=0)
    await _render_open_task(callback, state)
    await callback.answer()


@dp.callback_query(BrowseOpenTasksWizard.active, F.data.startswith("tasks:nav:"))
async def cb_tasks_nav(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    data = await state.get_data()
    idx = int(data.get("task_idx", 0))
    task_ids: list[int] = data.get("task_ids", [])
    if not task_ids:
        await callback.answer()
        return
    direction = callback.data.split(":")[-1]
    if direction == "next" and idx < len(task_ids) - 1:
        idx += 1
    elif direction == "prev" and idx > 0:
        idx -= 1
    await state.update_data(task_idx=idx)
    await _render_open_task(callback, state)
    await callback.answer()


@dp.callback_query(F.data == "tasks:latest")
async def cb_tasks_latest(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    async with SessionLocal() as session:
        user = await get_or_create_user(session, callback.from_user.id)
        task = await get_latest_task(session, user.id)
    if not task:
        await callback.message.edit_text("Задач пока нет", reply_markup=_tasks_menu())
        await callback.answer()
        return
    kb = _task_card_controls(task.id, has_prev=False, has_next=False)
    await callback.message.edit_text(_task_text(task), reply_markup=kb)
    await callback.answer()


@dp.callback_query(F.data == "tasks:statuses")
async def cb_tasks_statuses(callback: CallbackQuery) -> None:
    if not _allowed_callback(callback):
        return
    async with SessionLocal() as session:
        user = await get_or_create_user(session, callback.from_user.id)
        rows = await get_task_status_totals(session, user.id)
    if not rows:
        text = "Задач пока нет"
    else:
        text = "\n".join([f"{status}: {count}" for status, count in rows])
    await callback.message.edit_text(text, reply_markup=_tasks_menu())
    await callback.answer()


@dp.callback_query(F.data.startswith("task:set:"))
async def cb_task_set_status(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    _, _, task_id_s, status_s = callback.data.split(":")
    task_id = _safe_int(task_id_s)
    if task_id is None:
        await _audit_denied_access(
            "task_set_invalid_payload",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data},
        )
        await callback.answer("Некорректный запрос", show_alert=True)
        return
    try:
        status = TaskStatus(status_s)
    except Exception:
        await _audit_denied_access(
            "task_set_invalid_status",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data},
        )
        await callback.answer("Некорректный статус", show_alert=True)
        return

    async with SessionLocal() as session:
        user = await get_or_create_user(session, callback.from_user.id)
        ok = await update_task_status_for_user(session, task_id, user.id, status)
        task = await get_task_for_user(session, task_id, user.id)

    if not ok or not task:
        await _audit_denied_access(
            "task_set_forbidden",
            callback.from_user.id if callback.from_user else None,
            {"callback": callback.data, "task_id": task_id, "status": status_s},
        )
        await callback.answer("Задача недоступна", show_alert=True)
        return

    if task:
        data = await state.get_data()
        ids: list[int] = data.get("task_ids", [])
        idx = int(data.get("task_idx", 0))
        if ids and task_id in ids:
            idx = ids.index(task_id)
            await state.update_data(task_idx=idx)
            has_prev = idx > 0
            has_next = idx < len(ids) - 1
            await callback.message.edit_text(
                _task_text(task, pos=idx + 1, total=len(ids)),
                reply_markup=_task_card_controls(task.id, has_prev, has_next),
            )
        else:
            await callback.message.edit_text(
                _task_text(task), reply_markup=_task_card_controls(task.id, False, False)
            )
    await callback.answer("Статус обновлен")


async def _show_stats(message: Message) -> None:
    async with SessionLocal() as session:
        user = await get_or_create_user(session, message.from_user.id)
        msg_total = await get_total_message_count(session, user.id)
        task_total = await get_total_task_count(session, user.id)
        msg_by_source = await get_message_stats_by_source(session, user.id)
        task_by_source = await get_task_stats_by_source(session, user.id)

    lines = [
        f"Всего сообщений: {msg_total}",
        f"Всего задач: {task_total}",
        "",
        "Сообщения по источникам:",
    ]
    if msg_by_source:
        lines.extend([f"#{sid} [{stype}] {name}: {cnt}" for sid, name, stype, cnt in msg_by_source])
    else:
        lines.append("нет данных")

    lines.append("")
    lines.append("Задачи по источникам:")
    if task_by_source:
        lines.extend([f"#{sid} [{stype}] {name}: {cnt}" for sid, name, stype, cnt in task_by_source])
    else:
        lines.append("нет данных")

    await message.answer("\n".join(lines))


async def _show_errors(message: Message) -> None:
    actor_id = message.from_user.id if message.from_user else None
    if not _is_superuser(actor_id):
        await _audit_denied_access("errors_view_forbidden", actor_id, {"section": "errors"})
        await message.answer("Раздел ошибок доступен только администратору")
        return
    async with SessionLocal() as session:
        rows = await get_recent_errors(session, limit=10)
    if not rows:
        await message.answer("Ошибок не найдено")
        return
    lines = []
    for r in rows:
        lines.append(
            f"[{r.created_at.isoformat()}] {r.service} source_id={r.source_id or '-'}\n"
            f"{r.error_message[:300]}"
        )
    await message.answer("\n\n".join(lines))


@dp.message()
async def fallback(message: Message) -> None:
    if not _allowed_message(message):
        return
    await message.answer("Используйте кнопки меню", reply_markup=_main_keyboard())


@dp.callback_query(F.data == "cancel")
async def cb_cancel(callback: CallbackQuery, state: FSMContext) -> None:
    if not _allowed_callback(callback):
        return
    await state.clear()
    await callback.message.answer("Действие отменено", reply_markup=_main_keyboard())
    await callback.answer()


async def main() -> None:
    if not settings.bot_token:
        raise RuntimeError("BOT_TOKEN is empty")
    dp.update.middleware(AccessMiddleware())
    await dp.start_polling(bot)


if __name__ == "__main__":
    import asyncio

    asyncio.run(main())
