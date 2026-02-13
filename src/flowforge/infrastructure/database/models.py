"""
SQLAlchemy database models for FlowForge.

These models define the database schema and map domain models to the database.
"""

from datetime import datetime
from typing import Optional

from sqlalchemy import (
    JSON,
    Boolean,
    DateTime,
    Enum,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

from flowforge.domain.models.core import (
    DagRunState,
    DagState,
    TaskInstanceState,
    TaskTriggerType,
    WorkerState,
)


class Base(DeclarativeBase):
    """Base class for all ORM models."""

    pass


class DagModel(Base):
    """ORM model for DAG."""

    __tablename__ = "dags"

    id: Mapped[int] = mapped_column(primary_key=True)
    dag_id: Mapped[str] = mapped_column(String(255), unique=True, index=True)
    description: Mapped[str] = mapped_column(Text, default="")
    schedule_cron: Mapped[Optional[str]] = mapped_column(String(100))
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, index=True)
    state: Mapped[DagState] = mapped_column(Enum(DagState), default=DagState.ACTIVE)
    default_retries: Mapped[int] = mapped_column(Integer, default=2)
    max_concurrent_runs: Mapped[int] = mapped_column(Integer, default=1)
    timeout_seconds: Mapped[Optional[int]] = mapped_column(Integer)
    owner: Mapped[str] = mapped_column(String(255), default="airflow")
    tags: Mapped[dict] = mapped_column(JSON, default={})
    created_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, index=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, onupdate=datetime.utcnow
    )
    version: Mapped[int] = mapped_column(Integer, default=1)

    # Relationships
    runs: Mapped[list["DagRunModel"]] = relationship(
        back_populates="dag", cascade="all, delete-orphan"
    )
    code_versions: Mapped[list["DagCodeModel"]] = relationship(
        back_populates="dag", cascade="all, delete-orphan"
    )
    dependencies: Mapped[list["TaskDependencyModel"]] = relationship(
        back_populates="dag", cascade="all, delete-orphan"
    )

    __table_args__ = (
        Index("ix_dag_is_active_schedule", "is_active", "schedule_cron"),
    )


class DagRunModel(Base):
    """ORM model for DAG run."""

    __tablename__ = "dag_runs"

    id: Mapped[int] = mapped_column(primary_key=True)
    dag_id: Mapped[str] = mapped_column(
        String(255), ForeignKey("dags.dag_id", ondelete="CASCADE"), index=True
    )
    run_id: Mapped[str] = mapped_column(String(255))  # ISO format datetime
    state: Mapped[DagRunState] = mapped_column(Enum(DagRunState), index=True)
    execution_date: Mapped[datetime] = mapped_column(DateTime, index=True)
    start_date: Mapped[Optional[datetime]] = mapped_column(DateTime)
    end_date: Mapped[Optional[datetime]] = mapped_column(DateTime)
    triggered_by: Mapped[TaskTriggerType] = mapped_column(
        Enum(TaskTriggerType), default=TaskTriggerType.MANUAL
    )
    config: Mapped[dict] = mapped_column(JSON, default={})
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, onupdate=datetime.utcnow
    )

    # Relationships
    dag: Mapped["DagModel"] = relationship(back_populates="runs")
    task_instances: Mapped[list["TaskInstanceModel"]] = relationship(
        back_populates="dag_run", cascade="all, delete-orphan"
    )

    __table_args__ = (
        UniqueConstraint("dag_id", "run_id", name="uq_dag_run_id"),
        Index("ix_dag_run_state_execution_date", "state", "execution_date"),
    )


class TaskInstanceModel(Base):
    """ORM model for task instance."""

    __tablename__ = "task_instances"

    id: Mapped[int] = mapped_column(primary_key=True)
    dag_id: Mapped[str] = mapped_column(String(255), index=True)
    task_id: Mapped[str] = mapped_column(String(255), index=True)
    dag_run_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("dag_runs.id", ondelete="CASCADE"), index=True
    )
    state: Mapped[TaskInstanceState] = mapped_column(Enum(TaskInstanceState), index=True)
    attempt_number: Mapped[int] = mapped_column(Integer, default=0)
    max_retries: Mapped[int] = mapped_column(Integer, default=2)
    start_date: Mapped[Optional[datetime]] = mapped_column(DateTime)
    end_date: Mapped[Optional[datetime]] = mapped_column(DateTime)
    duration_seconds: Mapped[Optional[float]] = mapped_column()
    worker_id: Mapped[Optional[str]] = mapped_column(String(255))
    result: Mapped[dict] = mapped_column(JSON, default={})
    error_message: Mapped[Optional[str]] = mapped_column(Text)
    error_traceback: Mapped[Optional[str]] = mapped_column(Text)
    queued_at: Mapped[Optional[datetime]] = mapped_column(DateTime)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, onupdate=datetime.utcnow
    )

    # Relationships
    dag_run: Mapped["DagRunModel"] = relationship(back_populates="task_instances")

    __table_args__ = (
        UniqueConstraint("dag_run_id", "task_id", name="uq_task_instance"),
        Index("ix_task_instance_state_dag_id", "state", "dag_id"),
        Index("ix_task_instance_worker_id", "worker_id"),
    )


class WorkerModel(Base):
    """ORM model for worker."""

    __tablename__ = "workers"

    id: Mapped[int] = mapped_column(primary_key=True)
    worker_id: Mapped[str] = mapped_column(String(255), unique=True, index=True)
    hostname: Mapped[str] = mapped_column(String(255))
    state: Mapped[WorkerState] = mapped_column(Enum(WorkerState), index=True)
    last_heartbeat: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, onupdate=datetime.utcnow
    )
    current_task_id: Mapped[Optional[str]] = mapped_column(String(255))
    tasks_completed: Mapped[int] = mapped_column(Integer, default=0)
    tasks_failed: Mapped[int] = mapped_column(Integer, default=0)
    started_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)
    metadata: Mapped[dict] = mapped_column(JSON, default={})
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)

    __table_args__ = (
        Index("ix_worker_state_heartbeat", "state", "last_heartbeat"),
    )


class TaskDependencyModel(Base):
    """ORM model for task dependencies (explicit edges in DAG)."""

    __tablename__ = "task_dependencies"

    id: Mapped[int] = mapped_column(primary_key=True)
    dag_id: Mapped[str] = mapped_column(
        String(255), ForeignKey("dags.dag_id", ondelete="CASCADE"), index=True
    )
    task_id: Mapped[str] = mapped_column(String(255), index=True)
    depends_on_task_id: Mapped[str] = mapped_column(String(255), index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)

    # Relationships
    dag: Mapped["DagModel"] = relationship(back_populates="dependencies")

    __table_args__ = (
        UniqueConstraint("dag_id", "task_id", "depends_on_task_id",
                        name="uq_task_dependency"),
    )


class DagCodeModel(Base):
    """ORM model for DAG source code versioning."""

    __tablename__ = "dag_code"

    id: Mapped[int] = mapped_column(primary_key=True)
    dag_id: Mapped[str] = mapped_column(
        String(255), ForeignKey("dags.dag_id", ondelete="CASCADE"), index=True
    )
    source_code: Mapped[str] = mapped_column(Text)
    code_hash: Mapped[str] = mapped_column(String(64))  # SHA256 hash
    version: Mapped[int] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)

    # Relationships
    dag: Mapped["DagModel"] = relationship(back_populates="code_versions")

    __table_args__ = (
        UniqueConstraint("dag_id", "version", name="uq_dag_code_version"),
        Index("ix_dag_code_hash", "code_hash"),
    )
