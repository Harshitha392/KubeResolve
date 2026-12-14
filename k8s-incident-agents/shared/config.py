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
    langfuse_public_key: str = ""
    langfuse_secret_key: str = ""
    langfuse_host: str = "https://cloud.langfuse.com"
    langfuse_enabled: bool = False
    langfuse_capture_content: bool = False
    langfuse_capture_max_chars: int = 4000
    langfuse_sample_rate: float = 1.0
    app_release: str = "git"

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


settings = Settings()
