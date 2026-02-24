DO $$ BEGIN
  CREATE TYPE source_type AS ENUM ('telegram', 'telegram_reader', 'email', 'loadtest');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;
DO $$ BEGIN
  ALTER TYPE source_type ADD VALUE IF NOT EXISTS 'telegram_reader';
EXCEPTION WHEN undefined_object THEN NULL;
END $$;
DO $$ BEGIN
  ALTER TYPE source_type ADD VALUE IF NOT EXISTS 'loadtest';
EXCEPTION WHEN undefined_object THEN NULL;
END $$;

DO $$ BEGIN
  CREATE TYPE task_status AS ENUM ('new', 'in_progress', 'done', 'canceled');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
  CREATE TYPE call_target AS ENUM ('all_participants', 'email_addressee', 'shepaland', 'other');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

CREATE TABLE IF NOT EXISTS app_users (
  id SERIAL PRIMARY KEY,
  tg_user_id BIGINT NOT NULL UNIQUE,
  enabled BOOLEAN NOT NULL DEFAULT true,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
ALTER TABLE app_users ADD COLUMN IF NOT EXISTS enabled BOOLEAN NOT NULL DEFAULT true;

CREATE TABLE IF NOT EXISTS sources (
  id SERIAL PRIMARY KEY,
  user_id INT NOT NULL REFERENCES app_users(id) ON DELETE CASCADE,
  type source_type NOT NULL,
  name VARCHAR(255) NOT NULL,
  enabled BOOLEAN NOT NULL DEFAULT true,
  config JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(user_id, type, name)
);

CREATE TABLE IF NOT EXISTS telegram_watches (
  id SERIAL PRIMARY KEY,
  source_id INT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
  chat_key VARCHAR(255) NOT NULL,
  label VARCHAR(255) NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT uq_tg_watch_source_chat UNIQUE(source_id, chat_key)
);

CREATE TABLE IF NOT EXISTS telegram_reader_bots (
  id SERIAL PRIMARY KEY,
  source_id INT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
  secret_name VARCHAR(255) NOT NULL,
  bot_id BIGINT NOT NULL,
  bot_username VARCHAR(255) NOT NULL DEFAULT '',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT uq_tg_reader_source UNIQUE(source_id),
  CONSTRAINT uq_tg_reader_bot_id UNIQUE(bot_id)
);

CREATE TABLE IF NOT EXISTS messages (
  id SERIAL PRIMARY KEY,
  source_id INT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
  channel_key VARCHAR(255) NOT NULL,
  channel_name VARCHAR(255) NOT NULL,
  external_id VARCHAR(255) NOT NULL,
  sender VARCHAR(255) NOT NULL DEFAULT '',
  sent_at TIMESTAMPTZ NOT NULL,
  text TEXT NOT NULL,
  raw_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT uq_message_external UNIQUE(source_id, channel_key, external_id)
);
CREATE INDEX IF NOT EXISTS idx_message_channel_ts ON messages(source_id, channel_key, sent_at);

CREATE TABLE IF NOT EXISTS source_cursors (
  id SERIAL PRIMARY KEY,
  source_id INT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
  cursor_key VARCHAR(255) NOT NULL,
  cursor_value VARCHAR(255) NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT uq_source_cursor UNIQUE(source_id, cursor_key)
);

CREATE TABLE IF NOT EXISTS tasks (
  id SERIAL PRIMARY KEY,
  source_id INT NOT NULL REFERENCES sources(id) ON DELETE CASCADE,
  channel_key VARCHAR(255) NOT NULL,
  title VARCHAR(500) NOT NULL,
  description TEXT NOT NULL,
  uncertain BOOLEAN NOT NULL DEFAULT false,
  status task_status NOT NULL,
  call_target call_target NOT NULL DEFAULT 'other',
  target_reason TEXT NOT NULL DEFAULT '',
  target_confidence INT NOT NULL DEFAULT 0,
  dedupe_key VARCHAR(255) NOT NULL,
  llm_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT uq_task_dedupe UNIQUE(source_id, channel_key, dedupe_key)
);
CREATE INDEX IF NOT EXISTS idx_task_status ON tasks(status);
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS call_target call_target NOT NULL DEFAULT 'other';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS target_reason TEXT NOT NULL DEFAULT '';
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS target_confidence INT NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS app_settings (
  id SERIAL PRIMARY KEY,
  user_id INT NOT NULL REFERENCES app_users(id) ON DELETE CASCADE,
  key VARCHAR(255) NOT NULL,
  value VARCHAR(255) NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT uq_user_setting UNIQUE(user_id, key)
);

CREATE TABLE IF NOT EXISTS app_error_logs (
  id SERIAL PRIMARY KEY,
  service VARCHAR(120) NOT NULL,
  source_id INT REFERENCES sources(id) ON DELETE SET NULL,
  error_message TEXT NOT NULL,
  details TEXT NOT NULL DEFAULT '',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_app_error_created ON app_error_logs(created_at);

CREATE TABLE IF NOT EXISTS nt_runs (
  id SERIAL PRIMARY KEY,
  user_id INT NOT NULL REFERENCES app_users(id) ON DELETE CASCADE,
  run_id VARCHAR(64) NOT NULL UNIQUE,
  status VARCHAR(32) NOT NULL,
  started_at TIMESTAMPTZ NOT NULL,
  finished_at TIMESTAMPTZ,
  duration_seconds INT NOT NULL DEFAULT 0,
  rps INT NOT NULL DEFAULT 0,
  sent_messages INT NOT NULL DEFAULT 0,
  db_messages INT NOT NULL DEFAULT 0,
  db_tasks INT NOT NULL DEFAULT 0,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_nt_runs_user_started ON nt_runs(user_id, started_at DESC);
