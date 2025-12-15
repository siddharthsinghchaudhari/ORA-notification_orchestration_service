from pydantic_settings import BaseSettings
from pydantic import Field, AnyHttpUrl
from typing import List, Dict

class Settings(BaseSettings):

    REDIS_URL: str = "redis://localhost:6379/0"
    # Map event_code:channel → redis queue name
    QUEUE_STREAMS: Dict[str, str] = Field(
        {
            "otp:sms": "queue:sms:otp",
            "notification:sms": "queue:sms:notification"
        },
        env="QUEUE_STREAMS"
    )

    TEMPLATE_SERVICE_BASE: str = "http://127.0.0.1:8000"
    # KAFKA_BROKERS: List[str] = Field(["localhost:9092"], env="KAFKA_BROKERS")
    # Map event-code+channel => topic, e.g., "otp:sms" => "sms.otp"
    # KAFKA_TOPICS: Dict[str, str] = Field({}, env="KAFKA_TOPICS")
    IDENTITY_CACHE_SIZE: int = Field(1000, env="IDENTITY_CACHE_SIZE")
    # PRODUCER_MAX_INFLIGHT: int = Field(100, env="PRODUCER_MAX_INFLIGHT")
    TEMPLATE_TIMEOUT_SECONDS: int = Field(5, env="TEMPLATE_TIMEOUT_SECONDS")
    # concurrency: number of channels processed in parallel
    CHANNEL_CONCURRENCY: int = Field(5, env="CHANNEL_CONCURRENCY")

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"

settings = Settings()
