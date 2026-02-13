"""
Core domain models for FlowForge.

These models represent the fundamental concepts in the system:
- DAG: A directed acyclic graph of tasks
- DAGRun: An execution instance of a DAG
- TaskInstance: An execution instance of a task within a DAG run
- Worker: A process that executes tasks
"""

from dataclasses import dataclass,field
from datetime import datetime
from enum import Enum
from typing import Any, Optional
from uuid import UUID, uuid4


class DagState(str, Enum):
    """Valid states for a DAG."""

    ACTIVE = "active"
    INACTIVE = "inactive"
    PAUSED = "paused"


class DagRunState(str, Enum):
    """Valid states for a DAG run."""

    QUEUED = "queued"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"


class TaskInstanceState(str, Enum):
    """Valid states for a task instance."""

    PENDING = "pending"
    QUEUED = "queued"
    SCHEDULED = "scheduled"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    RETRY = "retry"
    SKIPPED = "skipped"
    CANCELLED = "cancelled"


class WorkerState(str, Enum):
    """Valid states for a worker."""

    ONLINE = "online"
    OFFLINE = "offline"
    BUSY = "busy"
    DRAINING = "draining"


class TaskTriggerType(str, Enum):
    """Trigger type for DAG runs."""

    SCHEDULER = "scheduler"
    MANUAL = "manual"
    API = "api"
    WEBHOOK = "webhook"


@dataclass
class DAG:
    """
    Represents a Directed Acyclic Graph (workflow).

    A DAG is a collection of tasks with defined dependencies.
    """

    dag_id: str
    description: str = ""
    schedule_cron: Optional[str] = None  # None = manual only
    is_active: bool = True
    default_retries: int = 2
    max_concurrent_runs: int = 1
    timeout_seconds: Optional[int] = None
    owner: str = "airflow"
    tags: list[str] = field(default_factory=list)
    created_at: datetime = field(default_factory=datetime.utcnow)
    updated_at: datetime = field(default_factory=datetime.utcnow)

    # These are populated during parsing
    tasks: dict[str, "Task"] = field(default_factory=dict)
    dependencies: dict[str, list[str]] = field(default_factory=dict)  # task_id -> [depends_on_ids]

    def __post_init__(self) -> None:
        """Validate DAG on creation."""
        if not self.dag_id:
            raise ValueError("dag_id cannot be empty")
        if not self.dag_id.isidentifier():
            raise ValueError(f"dag_id '{self.dag_id}' is not a valid Python identifier")

    def add_task(self, task: "Task") -> None:
        """Add a task to the DAG."""
        if task.task_id in self.tasks:
            raise ValueError(f"Task '{task.task_id}' already exists")
        self.tasks[task.task_id] = task
        if task.task_id not in self.dependencies:
            self.dependencies[task.task_id] = []

    def add_dependency(self, task_id: str, depends_on_task_id: str) -> None:
        """Add a dependency between tasks."""
        if task_id not in self.tasks:
            raise ValueError(f"Task '{task_id}' not found in DAG")
        if depends_on_task_id not in self.tasks:
            raise ValueError(f"Task '{depends_on_task_id}' not found in DAG")

        if depends_on_task_id not in self.dependencies[task_id]:
            self.dependencies[task_id].append(depends_on_task_id)


@dataclass
class Task:
    """
    Represents a single task within a DAG.

    A task is a unit of work to be executed.
    """

    task_id: str
    task_type: str  # "python", "bash", "sql", etc.
    callable_ref: Optional[str] = None
    params: dict[str, Any] = field(default_factory=dict)
    retries: int = 2
    timeout_seconds: Optional[int] = None
    priority: int = 5  # 1 (highest) to 10 (lowest)
    depends_on: list[str] = field(default_factory=list)
    created_at: datetime = field(default_factory=datetime.utcnow)

    def __post_init__(self) -> None:
        """Validate task on creation."""
        if not self.task_id:
            raise ValueError("task_id cannot be empty")
        if not self.task_id.isidentifier():
            raise ValueError(f"task_id '{self.task_id}' is not a valid Python identifier")
        if not 1 <= self.priority <= 10:
            raise ValueError("priority must be between 1 and 10")


@dataclass
class DAGRun:
    """
    Represents an execution instance of a DAG.

    Each DAG run tracks the state and progress of executing all tasks in a DAG.
    """

    dag_run_id: UUID
    dag_id: str
    run_id: str  # Human-readable, e.g., "2024-01-15T10:00:00"
    state: DagRunState = DagRunState.QUEUED
    execution_date: datetime = field(default_factory=datetime.utcnow)
    start_date: Optional[datetime] = None
    end_date: Optional[datetime] = None
    triggered_by: TaskTriggerType = TaskTriggerType.MANUAL
    config: dict[str, Any] = field(default_factory=dict)
    created_at: datetime = field(default_factory=datetime.utcnow)

    def __post_init__(self) -> None:
        """Validate DAG run on creation."""
        if not self.dag_id:
            raise ValueError("dag_id cannot be empty")

    def is_finished(self) -> bool:
        """Check if DAG run is finished (terminal state)."""
        return self.state in (
            DagRunState.SUCCESS,
            DagRunState.FAILED,
            DagRunState.CANCELLED,
        )


@dataclass
class TaskInstance:
    """
    Represents an execution instance of a task within a DAG run.

    Tracks the state, attempts, and results of task execution.
    """

    task_instance_id: UUID
    dag_id: str
    task_id: str
    dag_run_id: UUID
    state: TaskInstanceState = TaskInstanceState.PENDING
    attempt_number: int = 0
    max_retries: int = 2
    start_date: Optional[datetime] = None
    end_date: Optional[datetime] = None
    duration_seconds: Optional[float] = None
    worker_id: Optional[str] = None
    result: dict[str, Any] = field(default_factory=dict)
    error_message: Optional[str] = None
    error_traceback: Optional[str] = None
    queued_at: Optional[datetime] = None
    created_at: datetime = field(default_factory=datetime.utcnow)
    updated_at: datetime = field(default_factory=datetime.utcnow)

    def __post_init__(self) -> None:
        """Validate task instance on creation."""
        if not self.dag_id or not self.task_id:
            raise ValueError("dag_id and task_id cannot be empty")

    def is_finished(self) -> bool:
        """Check if task is in a terminal state."""
        return self.state in (
            TaskInstanceState.SUCCESS,
            TaskInstanceState.FAILED,
            TaskInstanceState.SKIPPED,
            TaskInstanceState.CANCELLED,
        )

    def is_running(self) -> bool:
        """Check if task is currently running."""
        return self.state == TaskInstanceState.RUNNING


@dataclass
class Worker:
    """
    Represents a worker process that executes tasks.

    Workers register themselves and send heartbeats.
    """

    worker_id: str
    hostname: str
    state: WorkerState = WorkerState.ONLINE
    last_heartbeat: datetime = field(default_factory=datetime.utcnow)
    current_task_id: Optional[str] = None
    tasks_completed: int = 0
    tasks_failed: int = 0
    started_at: datetime = field(default_factory=datetime.utcnow)
    metadata: dict[str, Any] = field(default_factory=dict)
    created_at: datetime = field(default_factory=datetime.utcnow)

    def is_healthy(self, heartbeat_timeout_seconds: int = 30) -> bool:
        """Check if worker is healthy based on heartbeat."""
        elapsed = (datetime.utcnow() - self.last_heartbeat).total_seconds()
        return elapsed < heartbeat_timeout_seconds and self.state != WorkerState.OFFLINE
