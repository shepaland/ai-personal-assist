# Personal Assistant (Telegram + Email -> Postgres -> DeepSeek Tasks)

MVP монорепозиторий для систематизации входящих коммуникаций:

- ingest текстовых сообщений из Telegram (личные чаты, группы, каналы)
- ingest текстовой части писем из Gmail/Mail.ru/Yandex (все папки)
- хранение сообщений и метаданных в Postgres
- обработка цепочек сообщений за окно контекста (по умолчанию 24 часа) через DeepSeek
- генерация задач на русском языке (включая uncertain задачи)
- Telegram control bot для управления источниками/настройками/задачами

## Структура

- `src/personal_assistant/bot.py` — Telegram control bot (только allowlist user)
- `src/personal_assistant/workers/telegram_ingestor.py` — сбор Telegram сообщений
- `src/personal_assistant/workers/telegram_reader_ingestor.py` — сбор сообщений через reader-ботов (Bot API)
- `src/personal_assistant/workers/email_ingestor.py` — сбор писем по IMAP из всех папок
- `src/personal_assistant/workers/task_processor.py` — LLM обработка цепочек и задачи
- `src/personal_assistant/models.py` — SQLAlchemy модели
- `src/personal_assistant/db.py` — подключение БД
- `scripts/init_db.sql` — SQL схема
- `k8s/*.yaml` — deployment/job/config/rbac для k3s

## Быстрый старт локально

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e .
psql "$DATABASE_URL" -f scripts/init_db.sql
```

Запуск компонентов:

```bash
python -m personal_assistant.bot
python -m personal_assistant.workers.telegram_ingestor
python -m personal_assistant.workers.telegram_reader_ingestor
python -m personal_assistant.workers.email_ingestor
python -m personal_assistant.workers.task_processor
```

## Переменные окружения

- `DATABASE_URL` — Postgres DSN
- `BOT_TOKEN` — Telegram Bot token
- `BOT_ALLOWLIST_USER_ID` — единственный разрешенный user id
- `K8S_NAMESPACE` — namespace, где хранить/читать Secrets
- `DEEPSEEK_API_KEY` — ключ API DeepSeek
- `DEEPSEEK_BASE_URL` — по умолчанию `https://api.deepseek.com`
- `DEEPSEEK_MODEL` — по умолчанию `deepseek-chat`
- `POLL_INTERVAL_SECONDS` — интервал опроса (по умолчанию 120)
- `OWNER_TG_ALIASES` — CSV алиасы Telegram пользователя (по умолчанию `shepaland,shepalan`)
- `OWNER_EMAIL_ALIASES` — CSV алиасы для email-адресата

## Важные примечания MVP

- Telegram ingest использует два механизма: Telethon user session (StringSession) и reader-боты по BOT_TOKEN.
- Control bot может сохранять креды email в Kubernetes Secret и метаданные в Postgres.
- Для Telegram auth в MVP задается ссылка на существующий K8s Secret с `API_ID`, `API_HASH`, `SESSION_STRING`.
- Reader-боты добавляются через control bot; токены хранятся в K8s Secret, источники создаются как `source_type=telegram_reader`.
- В задачах сохраняется `call_target`: `all_participants | email_addressee | shepaland | other`.

## Нагрузочное тестирование

- Для НТ добавлен `source_type=loadtest`.
- В control-боте (только superuser): `Настройки -> Параметры системы -> Нагрузочное тестирование`.
- Доступные действия:
  - задать длительность теста (секунды);
  - задать нагрузку (RPS);
  - запустить/остановить тест.
- Во время НТ `task_processor` использует встроенную заглушку LLM и не отправляет запросы в DeepSeek.
- Агент нагрузки: `scripts/load_tester_agent.py` (запускается на отдельной машине, читает `nt_*` настройки из БД и генерирует входящие сообщения в `messages` для `loadtest` source).
