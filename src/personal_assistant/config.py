from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/postgres"
    bot_token: str = ""
    bot_allowlist_user_id: int = 0
    bot_superuser_user_id: int = 0
    k8s_namespace: str = "personal-assistant"

    deepseek_api_key: str = ""
    deepseek_base_url: str = "https://api.deepseek.com"
    deepseek_model: str = "deepseek-chat"

    poll_interval_seconds: int = 120
    owner_tg_aliases: str = "shepaland,shepalan"
    owner_email_aliases: str = "a.shepelkin,shepelkin.a,alexey shepelkin,алексей шепелкин"


settings = Settings()
