from dataclasses import dataclass
from os import getenv

DEFAULT_DATABASE_URL = "postgresql+asyncpg://visits:visits@localhost:5432/visits"
DEFAULT_RABBITMQ_URL = "amqp://visits:visits@localhost:5672/"


@dataclass(frozen=True, slots=True)
class Settings:
    database_url: str
    rabbitmq_url: str

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            database_url=getenv("DATABASE_URL", DEFAULT_DATABASE_URL),
            rabbitmq_url=getenv("RABBITMQ_URL", DEFAULT_RABBITMQ_URL),
        )
