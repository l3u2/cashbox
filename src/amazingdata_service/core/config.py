from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration loaded from the local environment."""

    model_config = SettingsConfigDict(env_file=".env", env_prefix="AMAZINGDATA_", extra="ignore")

    http_host: str = "127.0.0.1"
    http_port: int = 8000
    http_workers: int = 1
    username: str | None = None
    password: str | None = None
    endpoints: str = ""
    sdk_timeout_seconds: float = 30.0
    max_query_codes: int = 100
    max_query_days: int = 366
    collection_config_path: str = "config/collection.toml"
