"""
State machine for workflow entities.

Implements valid state transitions for DAGRun and TaskInstance.
Uses the State pattern to ensure only valid transitions occur.
"""

from typing import Callable

from flowforge.domain.models.core import DagRunState, TaskInstanceState


class InvalidStateTransitionError(Exception):
    """Raised when an invalid state transition is attempted."""

    pass


class StateTransition:
    """Represents a valid state transition with optional metadata."""

    def __init__(
        self,
        from_state: DagRunState | TaskInstanceState,
        to_state: DagRunState | TaskInstanceState,
        on_transition: Callable[[], None] | None = None,
    ) -> None:
        self.from_state = from_state
        self.to_state = to_state
        self.on_transition = on_transition

    def can_transition(self) -> bool:
        """Check if this transition is allowed."""
        return True

    def execute(self) -> None:
        """Execute the transition callback if present."""
        if self.on_transition:
            self.on_transition()


class DagRunStateMachine:
    """
    State machine for DAG runs.

    Valid transitions:
    QUEUED -> RUNNING (start)
    QUEUED -> CANCELLED (cancel before start)
    RUNNING -> SUCCESS (all tasks succeeded)
    RUNNING -> FAILED (at least one task failed)
    RUNNING -> CANCELLED (cancel during execution)
    SUCCESS/FAILED/CANCELLED -> (terminal state, no further transitions)
    """

    # Define all valid transitions
    TRANSITIONS: dict[tuple[DagRunState, DagRunState], StateTransition] = {
        (DagRunState.QUEUED, DagRunState.RUNNING): StateTransition(
            DagRunState.QUEUED, DagRunState.RUNNING
        ),
        (DagRunState.QUEUED, DagRunState.CANCELLED): StateTransition(
            DagRunState.QUEUED, DagRunState.CANCELLED
        ),
        (DagRunState.RUNNING, DagRunState.SUCCESS): StateTransition(
            DagRunState.RUNNING, DagRunState.SUCCESS
        ),
        (DagRunState.RUNNING, DagRunState.FAILED): StateTransition(
            DagRunState.RUNNING, DagRunState.FAILED
        ),
        (DagRunState.RUNNING, DagRunState.CANCELLED): StateTransition(
            DagRunState.RUNNING, DagRunState.CANCELLED
        ),
    }

    @classmethod
    def can_transition(cls, from_state: DagRunState, to_state: DagRunState) -> bool:
        """Check if a state transition is valid."""
        return (from_state, to_state) in cls.TRANSITIONS

    @classmethod
    def validate_transition(
        cls, from_state: DagRunState, to_state: DagRunState
    ) -> None:
        """Validate a state transition, raising exception if invalid."""
        if not cls.can_transition(from_state, to_state):
            raise InvalidStateTransitionError(
                f"Cannot transition from {from_state.value} to {to_state.value}"
            )

    @classmethod
    def is_terminal_state(cls, state: DagRunState) -> bool:
        """Check if a state is terminal (no further transitions allowed)."""
        return state in (
            DagRunState.SUCCESS,
            DagRunState.FAILED,
            DagRunState.CANCELLED,
        )


class TaskInstanceStateMachine:
    """
    State machine for task instances.

    Valid transitions:
    PENDING -> QUEUED (ready to execute)
    PENDING -> SKIPPED (mark for skip)
    QUEUED -> SCHEDULED (assigned to worker)
    SCHEDULED -> RUNNING (worker started execution)
    RUNNING -> SUCCESS (task completed successfully)
    RUNNING -> FAILED (task failed)
    RUNNING -> RETRY (schedule for retry)
    FAILED -> RETRY (manual retry)
    RETRY -> QUEUED (after backoff, re-queue)
    * -> CANCELLED (cancel from any state)
    """

    TRANSITIONS: dict[tuple[TaskInstanceState, TaskInstanceState], StateTransition] = {
        # From PENDING
        (TaskInstanceState.PENDING, TaskInstanceState.QUEUED): StateTransition(
            TaskInstanceState.PENDING, TaskInstanceState.QUEUED
        ),
        (TaskInstanceState.PENDING, TaskInstanceState.SKIPPED): StateTransition(
            TaskInstanceState.PENDING, TaskInstanceState.SKIPPED
        ),
        # From QUEUED
        (TaskInstanceState.QUEUED, TaskInstanceState.SCHEDULED): StateTransition(
            TaskInstanceState.QUEUED, TaskInstanceState.SCHEDULED
        ),
        (TaskInstanceState.QUEUED, TaskInstanceState.CANCELLED): StateTransition(
            TaskInstanceState.QUEUED, TaskInstanceState.CANCELLED
        ),
        # From SCHEDULED
        (TaskInstanceState.SCHEDULED, TaskInstanceState.RUNNING): StateTransition(
            TaskInstanceState.SCHEDULED, TaskInstanceState.RUNNING
        ),
        (TaskInstanceState.SCHEDULED, TaskInstanceState.CANCELLED): StateTransition(
            TaskInstanceState.SCHEDULED, TaskInstanceState.CANCELLED
        ),
        # From RUNNING
        (TaskInstanceState.RUNNING, TaskInstanceState.SUCCESS): StateTransition(
            TaskInstanceState.RUNNING, TaskInstanceState.SUCCESS
        ),
        (TaskInstanceState.RUNNING, TaskInstanceState.FAILED): StateTransition(
            TaskInstanceState.RUNNING, TaskInstanceState.FAILED
        ),
        (TaskInstanceState.RUNNING, TaskInstanceState.CANCELLED): StateTransition(
            TaskInstanceState.RUNNING, TaskInstanceState.CANCELLED
        ),
        # From FAILED
        (TaskInstanceState.FAILED, TaskInstanceState.RETRY): StateTransition(
            TaskInstanceState.FAILED, TaskInstanceState.RETRY
        ),
        # From RETRY
        (TaskInstanceState.RETRY, TaskInstanceState.QUEUED): StateTransition(
            TaskInstanceState.RETRY, TaskInstanceState.QUEUED
        ),
    }

    @classmethod
    def can_transition(
        cls, from_state: TaskInstanceState, to_state: TaskInstanceState
    ) -> bool:
        """Check if a state transition is valid."""
        if to_state == TaskInstanceState.CANCELLED:
            # Can cancel from any non-terminal state
            return not cls.is_terminal_state(from_state) or from_state == TaskInstanceState.CANCELLED
        return (from_state, to_state) in cls.TRANSITIONS

    @classmethod
    def validate_transition(
        cls, from_state: TaskInstanceState, to_state: TaskInstanceState
    ) -> None:
        """Validate a state transition, raising exception if invalid."""
        if not cls.can_transition(from_state, to_state):
            raise InvalidStateTransitionError(
                f"Cannot transition from {from_state.value} to {to_state.value}"
            )

    @classmethod
    def is_terminal_state(cls, state: TaskInstanceState) -> bool:
        """Check if a state is terminal (no further transitions allowed)."""
        return state in (
            TaskInstanceState.SUCCESS,
            TaskInstanceState.FAILED,
            TaskInstanceState.SKIPPED,
            TaskInstanceState.CANCELLED,
        )

    @classmethod
    def is_retry_eligible(cls, attempt_number: int, max_retries: int) -> bool:
        """Check if a task can be retried based on attempt count."""
        return attempt_number < max_retries
