"""
DAG validator - ensures DAGs are valid before execution.

Performs:
1. Cycle detection (using DFS)
2. Duplicate task ID detection
3. Missing dependency detection
4. Self-dependency detection
5. Callable reference validation
"""

from typing import Optional

from flowforge.domain.models.core import DAG


class DagValidationError(Exception):
    """Raised when DAG validation fails."""

    pass


class DagValidator:
    """Validates DAG structure and constraints."""

    @staticmethod
    def validate(dag: DAG) -> None:
        """
        Validate a DAG structure.

        Raises:
            DagValidationError: If DAG is invalid
        """
        DagValidator._validate_not_empty(dag)
        DagValidator._detect_cycles(dag)
        DagValidator._validate_dependencies(dag)
        DagValidator._validate_task_ids(dag)

    @staticmethod
    def _validate_not_empty(dag: DAG) -> None:
        """Ensure DAG has at least one task."""
        if not dag.tasks:
            raise DagValidationError(f"DAG '{dag.dag_id}' has no tasks")

    @staticmethod
    def _validate_task_ids(dag: DAG) -> None:
        """Validate task IDs are unique and valid."""
        seen_ids: set[str] = set()

        for task_id in dag.tasks:
            if task_id in seen_ids:
                raise DagValidationError(f"Duplicate task_id: '{task_id}'")
            seen_ids.add(task_id)

            # Check for self-dependency
            if task_id in dag.dependencies.get(task_id, []):
                raise DagValidationError(
                    f"Task '{task_id}' has a self-dependency"
                )

    @staticmethod
    def _validate_dependencies(dag: DAG) -> None:
        """Validate that all dependencies reference existing tasks."""
        for task_id, depends_on_list in dag.dependencies.items():
            for dep_id in depends_on_list:
                if dep_id not in dag.tasks:
                    raise DagValidationError(
                        f"Task '{task_id}' depends on non-existent task '{dep_id}'"
                    )

    @staticmethod
    def _detect_cycles(dag: DAG) -> None:
        """
        Detect cycles in DAG using DFS.

        Uses color coding:
        - White (0): unvisited
        - Gray (1): visiting (in current path)
        - Black (2): visited (finished)

        Raises:
            DagValidationError: If a cycle is detected
        """
        colors: dict[str, int] = {task_id: 0 for task_id in dag.tasks}

        def dfs(task_id: str, path: list[str]) -> Optional[list[str]]:
            """
            Depth-first search for cycles.

            Returns the cycle path if found, None otherwise.
            """
            colors[task_id] = 1  # Mark as visiting
            path.append(task_id)

            for dep_id in dag.dependencies.get(task_id, []):
                if colors[dep_id] == 1:
                    # Found a back edge - cycle detected
                    cycle_start = path.index(dep_id)
                    return path[cycle_start:] + [dep_id]

                if colors[dep_id] == 0:
                    result = dfs(dep_id, path)
                    if result:
                        return result

            path.pop()
            colors[task_id] = 2  # Mark as visited
            return None

        # Run DFS from each unvisited node
        for task_id in dag.tasks:
            if colors[task_id] == 0:
                cycle = dfs(task_id, [])
                if cycle:
                    cycle_str = " -> ".join(cycle)
                    raise DagValidationError(
                        f"Cycle detected in DAG: {cycle_str}"
                    )

    @staticmethod
    def validate_callable_exists(dag: DAG) -> None:
        """
        Validate that all callable references can be imported.

        Note: This is optional as it requires module imports.
        Only call if you want strict validation at parse time.

        Raises:
            DagValidationError: If a callable cannot be imported
        """
        import importlib

        for task in dag.tasks.values():
            if task.callable_ref:
                try:
                    module_path, func_name = task.callable_ref.rsplit(".", 1)
                    module = importlib.import_module(module_path)
                    if not hasattr(module, func_name):
                        raise AttributeError(f"Function not found: {func_name}")
                    # Verify it's callable
                    func = getattr(module, func_name)
                    if not callable(func):
                        raise DagValidationError(
                            f"'{task.callable_ref}' is not callable"
                        )
                except Exception as e:
                    raise DagValidationError(
                        f"Task '{task.task_id}': Cannot import callable '{task.callable_ref}': {e}"
                    )


class ValidationResult:
    """Result of DAG validation."""

    def __init__(self, is_valid: bool, errors: Optional[list[str]] = None) -> None:
        """Initialize validation result."""
        self.is_valid = is_valid
        self.errors = errors or []

    def __bool__(self) -> bool:
        """Return True if validation passed."""
        return self.is_valid

    def __str__(self) -> str:
        """Return human-readable validation result."""
        if self.is_valid:
            return "DAG validation passed"
        return "DAG validation failed:\n" + "\n".join(f"  - {e}" for e in self.errors)


class DagValidatorV2:
    """
    Alternative validator that returns ValidationResult instead of raising.

    Useful for APIs that need to return validation errors to clients.
    """

    @staticmethod
    def validate(dag: DAG) -> ValidationResult:
        """
        Validate a DAG and return result.

        Args:
            dag: DAG to validate

        Returns:
            ValidationResult with is_valid and errors
        """
        errors: list[str] = []

        # Check not empty
        if not dag.tasks:
            errors.append(f"DAG '{dag.dag_id}' has no tasks")
            return ValidationResult(False, errors)

        # Check for duplicate task IDs
        seen_ids: set[str] = set()
        for task_id in dag.tasks:
            if task_id in seen_ids:
                errors.append(f"Duplicate task_id: '{task_id}'")
            seen_ids.add(task_id)

        # Check for self-dependencies
        for task_id in dag.tasks:
            if task_id in dag.dependencies.get(task_id, []):
                errors.append(f"Task '{task_id}' has a self-dependency")

        # Check dependencies exist
        for task_id, depends_on_list in dag.dependencies.items():
            for dep_id in depends_on_list:
                if dep_id not in dag.tasks:
                    errors.append(
                        f"Task '{task_id}' depends on non-existent task '{dep_id}'"
                    )

        if errors:
            return ValidationResult(False, errors)

        # Check for cycles
        cycle_error = DagValidatorV2._detect_cycles(dag)
        if cycle_error:
            errors.append(cycle_error)
            return ValidationResult(False, errors)

        return ValidationResult(True)

    @staticmethod
    def _detect_cycles(dag: DAG) -> Optional[str]:
        """
        Detect cycles in DAG.

        Returns error message if cycle found, None otherwise.
        """
        colors: dict[str, int] = {task_id: 0 for task_id in dag.tasks}

        def dfs(task_id: str, path: list[str]) -> Optional[str]:
            colors[task_id] = 1
            path.append(task_id)

            for dep_id in dag.dependencies.get(task_id, []):
                if colors[dep_id] == 1:
                    cycle_start = path.index(dep_id)
                    cycle = path[cycle_start:] + [dep_id]
                    cycle_str = " -> ".join(cycle)
                    return f"Cycle detected: {cycle_str}"

                if colors[dep_id] == 0:
                    result = dfs(dep_id, path)
                    if result:
                        return result

            path.pop()
            colors[task_id] = 2
            return None

        for task_id in dag.tasks:
            if colors[task_id] == 0:
                cycle_error = dfs(task_id, [])
                if cycle_error:
                    return cycle_error

        return None
