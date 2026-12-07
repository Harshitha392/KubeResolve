from pathlib import Path
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    ollama_url: str = "http://localhost:11434"
    chat_model: str = "llama3.1:8b"
    embedding_model: str = "nomic-embed-text"
    qdrant_url: str = "http://localhost:6333"
    retrieval_skip_threshold: float = 0.40
    retrieval_weak_threshold: float = 0.65
    kafka_bootstrap: str = "localhost:9092"
    redis_url: str = "redis://localhost:6379/0"
    max_attempts: int = 3

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


settings = Settings()
