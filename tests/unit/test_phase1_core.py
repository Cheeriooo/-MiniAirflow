"""
Unit tests for Phase 1 components: DAG models, validators, and resolvers.
"""

import pytest
from uuid import uuid4
from datetime import datetime

from flowforge.domain.models.core import (
    DAG,
    Task,
    DAGRun,
    TaskInstance,
    Worker,
    DagState,
    DagRunState,
    TaskInstanceState,
    WorkerState,
    TaskTriggerType,
)
from flowforge.domain.models.state_machine import (
    DagRunStateMachine,
    TaskInstanceStateMachine,
    InvalidStateTransitionError,
)
from flowforge.domain.services.dag_validator import (
    DagValidator,
    DagValidationError,
    DagValidatorV2,
)
from flowforge.domain.services.dependency_resolver import (
    DependencyResolver,
    ExecutionLevel,
)
from flowforge.domain.services.dag_parser import (
    PythonDagParser,
    YamlDagParser,
    JsonDagParser,
    DagParseError,
)


class TestDomainModels:
    """Test core domain models."""

    def test_dag_creation(self):
        """Test DAG creation with valid parameters."""
        dag = DAG(
            dag_id="test_dag",
            description="Test DAG",
            schedule_cron="0 * * * *",
        )
        assert dag.dag_id == "test_dag"
        assert dag.description == "Test DAG"
        assert dag.is_active is True
        assert dag.default_retries == 2

    def test_dag_invalid_id(self):
        """Test that invalid dag_id raises error."""
        with pytest.raises(ValueError, match="not a valid Python identifier"):
            DAG(dag_id="invalid-dag-id")

    def test_task_creation(self):
        """Test Task creation with valid parameters."""
        task = Task(
            task_id="extract",
            task_type="python",
            callable_ref="tasks.extract_data",
        )
        assert task.task_id == "extract"
        assert task.task_type == "python"
        assert task.priority == 5

    def test_task_priority_validation(self):
        """Test that invalid priority raises error."""
        with pytest.raises(ValueError, match="priority must be between 1 and 10"):
            Task(task_id="task1", task_type="python", priority=11)

    def test_dag_add_task(self):
        """Test adding tasks to DAG."""
        dag = DAG(dag_id="test_dag")
        task1 = Task(task_id="task1", task_type="python")
        task2 = Task(task_id="task2", task_type="python")

        dag.add_task(task1)
        dag.add_task(task2)

        assert len(dag.tasks) == 2
        assert dag.tasks["task1"] == task1

    def test_dag_add_duplicate_task(self):
        """Test that adding duplicate task raises error."""
        dag = DAG(dag_id="test_dag")
        task = Task(task_id="task1", task_type="python")
        dag.add_task(task)

        with pytest.raises(ValueError, match="already exists"):
            dag.add_task(task)

    def test_dag_run_creation(self):
        """Test DAGRun creation."""
        dag_run = DAGRun(
            dag_run_id=uuid4(),
            dag_id="test_dag",
            run_id="2024-01-01T00:00:00",
        )
        assert dag_run.state == DagRunState.QUEUED
        assert dag_run.triggered_by == TaskTriggerType.MANUAL

    def test_task_instance_creation(self):
        """Test TaskInstance creation."""
        task_instance = TaskInstance(
            task_instance_id=uuid4(),
            dag_id="test_dag",
            task_id="task1",
            dag_run_id=uuid4(),
        )
        assert task_instance.state == TaskInstanceState.PENDING
        assert task_instance.attempt_number == 0

    def test_worker_creation(self):
        """Test Worker creation."""
        worker = Worker(
            worker_id="worker-1",
            hostname="localhost",
        )
        assert worker.state == WorkerState.ONLINE
        assert worker.tasks_completed == 0

    def test_worker_health_check(self):
        """Test worker health check."""
        worker = Worker(worker_id="worker-1", hostname="localhost")
        assert worker.is_healthy() is True

        # Simulate stale heartbeat
        worker.last_heartbeat = datetime(2000, 1, 1)
        assert worker.is_healthy() is False


class TestStateMachine:
    """Test state machine transitions."""

    def test_dag_run_valid_transition_queued_to_running(self):
        """Test valid transition: QUEUED -> RUNNING."""
        assert DagRunStateMachine.can_transition(
            DagRunState.QUEUED, DagRunState.RUNNING
        )
        DagRunStateMachine.validate_transition(
            DagRunState.QUEUED, DagRunState.RUNNING
        )

    def test_dag_run_invalid_transition(self):
        """Test that invalid transition raises error."""
        with pytest.raises(InvalidStateTransitionError):
            DagRunStateMachine.validate_transition(
                DagRunState.SUCCESS, DagRunState.RUNNING
            )

    def test_dag_run_terminal_states(self):
        """Test identification of terminal states."""
        assert DagRunStateMachine.is_terminal_state(DagRunState.SUCCESS)
        assert DagRunStateMachine.is_terminal_state(DagRunState.FAILED)
        assert not DagRunStateMachine.is_terminal_state(DagRunState.RUNNING)

    def test_task_instance_valid_transitions(self):
        """Test valid task instance transitions."""
        transitions = [
            (TaskInstanceState.PENDING, TaskInstanceState.QUEUED),
            (TaskInstanceState.QUEUED, TaskInstanceState.SCHEDULED),
            (TaskInstanceState.SCHEDULED, TaskInstanceState.RUNNING),
            (TaskInstanceState.RUNNING, TaskInstanceState.SUCCESS),
        ]
        for from_state, to_state in transitions:
            assert TaskInstanceStateMachine.can_transition(from_state, to_state)

    def test_task_instance_cancel_from_any_state(self):
        """Test that task can be cancelled from any non-terminal state."""
        for state in [
            TaskInstanceState.PENDING,
            TaskInstanceState.QUEUED,
            TaskInstanceState.RUNNING,
        ]:
            assert TaskInstanceStateMachine.can_transition(
                state, TaskInstanceState.CANCELLED
            )

    def test_task_instance_retry_eligibility(self):
        """Test retry eligibility check."""
        assert TaskInstanceStateMachine.is_retry_eligible(0, 3)
        assert TaskInstanceStateMachine.is_retry_eligible(2, 3)
        assert not TaskInstanceStateMachine.is_retry_eligible(3, 3)


class TestDagValidator:
    """Test DAG validation."""

    def test_validate_empty_dag(self):
        """Test that empty DAG raises error."""
        dag = DAG(dag_id="empty_dag")
        with pytest.raises(DagValidationError, match="has no tasks"):
            DagValidator.validate(dag)

    def test_validate_simple_dag(self):
        """Test validation of simple linear DAG."""
        dag = DAG(dag_id="test_dag")
        task1 = Task(task_id="task1", task_type="python")
        task2 = Task(task_id="task2", task_type="python")

        dag.add_task(task1)
        dag.add_task(task2)
        dag.add_dependency("task2", "task1")

        # Should not raise
        DagValidator.validate(dag)

    def test_validate_cycle_detection(self):
        """Test cycle detection."""
        dag = DAG(dag_id="cyclic_dag")
        task1 = Task(task_id="task1", task_type="python")
        task2 = Task(task_id="task2", task_type="python")
        task3 = Task(task_id="task3", task_type="python")

        dag.add_task(task1)
        dag.add_task(task2)
        dag.add_task(task3)

        dag.add_dependency("task2", "task1")
        dag.add_dependency("task3", "task2")
        dag.add_dependency("task1", "task3")  # Creates cycle

        with pytest.raises(DagValidationError, match="Cycle"):
            DagValidator.validate(dag)

    def test_validate_self_dependency(self):
        """Test detection of self-dependency."""
        dag = DAG(dag_id="self_dep_dag")
        task = Task(task_id="task1", task_type="python")
        dag.add_task(task)
        dag.add_dependency("task1", "task1")

        # Self-dependency is detected as a cycle
        with pytest.raises(DagValidationError, match="Cycle detected"):
            DagValidator.validate(dag)

    def test_validate_missing_dependency(self):
        """Test detection of missing dependency."""
        dag = DAG(dag_id="missing_dep_dag")
        task = Task(task_id="task1", task_type="python")
        dag.add_task(task)
        
        # add_dependency raises ValueError directly if task doesn't exist
        with pytest.raises(ValueError, match="not found"):
            dag.add_dependency("task1", "nonexistent")

    def test_validator_v2_returns_result(self):
        """Test ValidatorV2 returns ValidationResult."""
        dag = DAG(dag_id="empty_dag")
        result = DagValidatorV2.validate(dag)
        assert not result.is_valid
        assert any("no tasks" in e for e in result.errors)


class TestDependencyResolver:
    """Test dependency resolution."""

    def test_resolve_linear_dag(self):
        """Test resolution of linear DAG."""
        dag = DAG(dag_id="linear_dag")
        task1 = Task(task_id="task1", task_type="python")
        task2 = Task(task_id="task2", task_type="python")
        task3 = Task(task_id="task3", task_type="python")

        dag.add_task(task1)
        dag.add_task(task2)
        dag.add_task(task3)
        dag.add_dependency("task2", "task1")
        dag.add_dependency("task3", "task2")

        levels = DependencyResolver.resolve(dag)

        assert len(levels) == 3
        assert levels[0].level == 0
        assert levels[0].task_ids == ["task1"]
        assert levels[1].task_ids == ["task2"]
        assert levels[2].task_ids == ["task3"]

    def test_resolve_parallel_dag(self):
        """Test resolution of parallel tasks."""
        dag = DAG(dag_id="parallel_dag")
        task1 = Task(task_id="task1", task_type="python")
        task2 = Task(task_id="task2", task_type="python")
        task3 = Task(task_id="task3", task_type="python")
        task4 = Task(task_id="task4", task_type="python")

        dag.add_task(task1)
        dag.add_task(task2)
        dag.add_task(task3)
        dag.add_task(task4)

        # task2 and task3 both depend on task1
        dag.add_dependency("task2", "task1")
        dag.add_dependency("task3", "task1")
        # Both feed into task4
        dag.add_dependency("task4", "task2")
        dag.add_dependency("task4", "task3")

        levels = DependencyResolver.resolve(dag)

        assert len(levels) == 3
        assert levels[0].task_ids == ["task1"]
        assert set(levels[1].task_ids) == {"task2", "task3"}  # Parallel
        assert levels[2].task_ids == ["task4"]

    def test_get_ready_tasks(self):
        """Test getting ready tasks for execution."""
        dag = DAG(dag_id="test_dag")
        task1 = Task(task_id="task1", task_type="python")
        task2 = Task(task_id="task2", task_type="python")
        task3 = Task(task_id="task3", task_type="python")

        dag.add_task(task1)
        dag.add_task(task2)
        dag.add_task(task3)
        dag.add_dependency("task2", "task1")
        dag.add_dependency("task3", "task1")

        # Initially, only task1 is ready
        ready = DependencyResolver.get_ready_tasks(dag, set())
        assert ready == ["task1"]

        # After task1 completes, task2 and task3 are ready
        ready = DependencyResolver.get_ready_tasks(dag, {"task1"})
        assert set(ready) == {"task2", "task3"}

        # After all complete, none are ready
        ready = DependencyResolver.get_ready_tasks(dag, {"task1", "task2", "task3"})
        assert ready == []

    def test_find_root_tasks(self):
        """Test finding root tasks."""
        dag = DAG(dag_id="test_dag")
        task1 = Task(task_id="task1", task_type="python")
        task2 = Task(task_id="task2", task_type="python")
        task3 = Task(task_id="task3", task_type="python")

        dag.add_task(task1)
        dag.add_task(task2)
        dag.add_task(task3)
        dag.add_dependency("task3", "task1")

        root_tasks = DependencyResolver.find_root_tasks(dag)
        assert set(root_tasks) == {"task1", "task2"}

    def test_find_leaf_tasks(self):
        """Test finding leaf tasks."""
        dag = DAG(dag_id="test_dag")
        task1 = Task(task_id="task1", task_type="python")
        task2 = Task(task_id="task2", task_type="python")
        task3 = Task(task_id="task3", task_type="python")

        dag.add_task(task1)
        dag.add_task(task2)
        dag.add_task(task3)
        dag.add_dependency("task2", "task1")
        dag.add_dependency("task3", "task2")

        leaf_tasks = DependencyResolver.find_leaf_tasks(dag)
        assert leaf_tasks == ["task3"]

    def test_get_downstream_tasks(self):
        """Test getting downstream tasks."""
        dag = DAG(dag_id="test_dag")
        task1 = Task(task_id="task1", task_type="python")
        task2 = Task(task_id="task2", task_type="python")
        task3 = Task(task_id="task3", task_type="python")

        dag.add_task(task1)
        dag.add_task(task2)
        dag.add_task(task3)
        dag.add_dependency("task2", "task1")
        dag.add_dependency("task3", "task2")

        downstream = DependencyResolver.get_downstream_tasks(dag, "task1")
        assert downstream == {"task2", "task3"}

    def test_get_upstream_tasks(self):
        """Test getting upstream tasks."""
        dag = DAG(dag_id="test_dag")
        task1 = Task(task_id="task1", task_type="python")
        task2 = Task(task_id="task2", task_type="python")
        task3 = Task(task_id="task3", task_type="python")

        dag.add_task(task1)
        dag.add_task(task2)
        dag.add_task(task3)
        dag.add_dependency("task2", "task1")
        dag.add_dependency("task3", "task2")

        # Upstream of task3 includes task2 and task1
        upstream = DependencyResolver.get_upstream_tasks(dag, "task3")
        assert upstream == {"task1", "task2"}

    def test_critical_path_length(self):
        """Test critical path length calculation."""
        dag = DAG(dag_id="test_dag")
        task1 = Task(task_id="task1", task_type="python")
        task2 = Task(task_id="task2", task_type="python")
        task3 = Task(task_id="task3", task_type="python")

        dag.add_task(task1)
        dag.add_task(task2)
        dag.add_task(task3)
        dag.add_dependency("task2", "task1")
        dag.add_dependency("task3", "task2")

        length = DependencyResolver.count_critical_path_length(dag)
        assert length == 3


class TestDagParser:
    """Test DAG parsing."""

    def test_yaml_parse_simple_dag(self):
        """Test parsing simple YAML DAG."""
        yaml_content = """
dag_id: test_dag
description: "Test DAG"
schedule: "0 * * * *"
default_retries: 2
tasks:
  - id: task1
    type: python
    callable: tasks.task1_func
  - id: task2
    type: python
    callable: tasks.task2_func
    depends_on: [task1]
"""
        dags = YamlDagParser.parse_string(yaml_content)

        assert "test_dag" in dags
        dag = dags["test_dag"]
        assert len(dag.tasks) == 2
        assert dag.dependencies["task2"] == ["task1"]

    def test_yaml_parse_missing_dag_id(self):
        """Test that missing dag_id raises error."""
        yaml_content = """
description: "Test DAG"
tasks: []
"""
        with pytest.raises(DagParseError, match="must have 'dag_id'"):
            YamlDagParser.parse_string(yaml_content)

    def test_json_parse_simple_dag(self):
        """Test parsing simple JSON DAG."""
        import json

        dag_config = {
            "dag_id": "test_dag",
            "description": "Test DAG",
            "schedule": "0 * * * *",
            "tasks": [
                {"id": "task1", "type": "python", "callable": "tasks.task1"},
                {"id": "task2", "type": "python", "callable": "tasks.task2", "depends_on": ["task1"]},
            ],
        }
        json_content = json.dumps(dag_config)
        dags = JsonDagParser.parse_string(json_content)

        assert "test_dag" in dags
        dag = dags["test_dag"]
        assert len(dag.tasks) == 2
