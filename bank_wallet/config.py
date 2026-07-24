from pathlib import Path
from functools import cached_property
from pydantic_settings import BaseSettings, SettingsConfigDict

BASE_DIR = Path(__file__).resolve().parent.parent
CERTS_DIR = Path(BASE_DIR) / "certs"

class Settings(BaseSettings):
    WALLET_DB_USER: str
    WALLET_DB_PASSWORD: str
    WALLET_DB_NAME: str

    WALLET_DB_HOST: str
    WALLET_DB_PORT: int

    REDIS_URL: str
    KAFKA_BOOTSTRAP_SERVERS: str
    AUTH_SERVICE_URL: str = "http://localhost:8000"

    INTERNAL_SECRET_TOKEN: str

    DB_ECHO: bool = False

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore"
    )

    @cached_property
    def private_key(self) -> str:
        return (CERTS_DIR / "private_key.pem").read_text(encoding="utf-8")

    @cached_property
    def public_key(self) -> str:
        return (CERTS_DIR / "public_key.pem").read_text(encoding="utf-8")

settings = Settings()