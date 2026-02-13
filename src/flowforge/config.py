"""
Configuration management for FlowForge.

Uses environment variables with sensible defaults for a 12-factor app.
"""

from enum import Enum
from pathlib import Path
from typing import Optional

from pydantic_settings import BaseSettings


class Environment(str, Enum):
    """Environment types."""

    DEVELOPMENT = "development"
    TESTING = "testing"
    PRODUCTION = "production"


class DatabaseSettings(BaseSettings):
    """Database configuration."""

    url: str = "postgresql://flowforge:flowforge@localhost:5432/flowforge"
    echo: bool = False
    pool_size: int = 20
    max_overflow: int = 10
    pool_pre_ping: bool = True

    class Config:
        env_prefix = "DATABASE_"


class RedisSettings(BaseSettings):
    """Redis configuration."""

    url: str = "redis://localhost:6379/0"
    timeout: int = 5
    max_retries: int = 3
    retry_on_timeout: bool = True

    class Config:
        env_prefix = "REDIS_"


class SchedulerSettings(BaseSettings):
    """Scheduler configuration."""

    tick_interval_seconds: int = 5
    max_dag_runs_per_dag: int = 1
    max_tasks_per_tick: int = 100
    parallelism_limit: int = 128
    max_concurrent_dag_runs: Optional[int] = None
    catchup_enabled: bool = True
    lock_timeout_seconds: int = 30

    class Config:
        env_prefix = "SCHEDULER_"


class WorkerSettings(BaseSettings):
    """Worker configuration."""

    max_concurrent_tasks: int = 4
    heartbeat_interval_seconds: int = 10
    heartbeat_timeout_seconds: int = 30
    task_poll_interval_seconds: int = 1
    graceful_shutdown_timeout_seconds: int = 60

    class Config:
        env_prefix = "WORKER_"


class Settings(BaseSettings):
    """Main application settings."""

    # Environment
    environment: Environment = Environment.DEVELOPMENT
    debug: bool = False

    # Logging
    log_level: str = "INFO"
    log_format: str = "json"  # json or text

    # Database
    database: DatabaseSettings = DatabaseSettings()

    # Redis
    redis: RedisSettings = RedisSettings()

    # Scheduler
    scheduler: SchedulerSettings = SchedulerSettings()

    # Worker
    worker: WorkerSettings = WorkerSettings()

    # API
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    api_title: str = "FlowForge API"
    api_version: str = "0.1.0"
    api_docs_enabled: bool = True

    # Security
    api_key_header: str = "X-API-Key"
    api_keys: list[str] = []  # Empty = disabled

    # Project
    project_root: Path = Path(__file__).parent.parent.parent

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        case_sensitive = False

    @property
    def is_production(self) -> bool:
        """Check if running in production."""
        return self.environment == Environment.PRODUCTION

    @property
    def is_testing(self) -> bool:
        """Check if running in testing mode."""
        return self.environment == Environment.TESTING

    @property
    def is_development(self) -> bool:
        """Check if running in development mode."""
        return self.environment == Environment.DEVELOPMENT


# Global settings instance
settings = Settings()
