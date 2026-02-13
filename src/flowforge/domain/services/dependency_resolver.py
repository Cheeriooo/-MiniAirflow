"""
Dependency resolver - determines task execution order and parallelization.

Uses topological sort to identify:
1. Linear chains of tasks
2. Parallel execution levels
3. Fan-out and fan-in patterns
"""

from collections import deque
from dataclasses import dataclass

from flowforge.domain.models.core import DAG


@dataclass
class ExecutionLevel:
    """A level of tasks that can be executed in parallel."""

    level: int
    task_ids: list[str]


class DependencyResolver:
    """Resolves task dependencies to determine execution order."""

    @staticmethod
    def resolve(dag: DAG) -> list[ExecutionLevel]:
        """
        Resolve task dependencies using topological sort.

        Returns tasks grouped into levels where tasks at the same level
        can be executed in parallel.

        Args:
            dag: DAG to resolve

        Returns:
            List of ExecutionLevel objects in execution order

        Algorithm:
        1. For each task, calculate its depth (longest path from root)
        2. Group tasks by depth
        3. Return levels in depth order
        """
        if not dag.tasks:
            return []

        # Build reverse dependency map (task -> tasks that depend on it)
        dependents: dict[str, list[str]] = {task_id: [] for task_id in dag.tasks}

        for task_id, deps in dag.dependencies.items():
            for dep_id in deps:
                dependents[dep_id].append(task_id)

        # Calculate depth (longest path from any root) for each task
        depths: dict[str, int] = {}

        def get_depth(task_id: str) -> int:
            """Calculate depth for a task (memoized)."""
            if task_id in depths:
                return depths[task_id]

            # If no dependencies, depth is 0 (root task)
            deps = dag.dependencies.get(task_id, [])
            if not deps:
                depths[task_id] = 0
                return 0

            # Depth is 1 + max depth of dependencies
            max_dep_depth = max(get_depth(dep_id) for dep_id in deps)
            depths[task_id] = max_dep_depth + 1
            return depths[task_id]

        # Calculate depth for all tasks
        for task_id in dag.tasks:
            get_depth(task_id)

        # Group tasks by depth
        levels_dict: dict[int, list[str]] = {}
        for task_id, depth in depths.items():
            if depth not in levels_dict:
                levels_dict[depth] = []
            levels_dict[depth].append(task_id)

        # Sort by level and create ExecutionLevel objects
        levels = [
            ExecutionLevel(level=level, task_ids=sorted(task_ids))
            for level, task_ids in sorted(levels_dict.items())
        ]

        return levels

    @staticmethod
    def get_ready_tasks(dag: DAG, completed_tasks: set[str]) -> list[str]:
        """
        Get tasks that are ready to execute.

        A task is ready if all its dependencies have been completed.

        Args:
            dag: DAG to analyze
            completed_tasks: Set of task IDs that have already been completed

        Returns:
            List of task IDs ready to execute
        """
        ready_tasks = []

        for task_id, dependencies in dag.dependencies.items():
            # Skip if already completed
            if task_id in completed_tasks:
                continue

            # Check if all dependencies are completed
            if all(dep_id in completed_tasks for dep_id in dependencies):
                ready_tasks.append(task_id)

        return sorted(ready_tasks)

    @staticmethod
    def get_downstream_tasks(dag: DAG, task_id: str) -> set[str]:
        """
        Get all tasks downstream of a given task.

        Args:
            dag: DAG to analyze
            task_id: Task ID to find downstream tasks for

        Returns:
            Set of task IDs downstream of the given task
        """
        downstream = set()
        queue = deque([task_id])

        while queue:
            current = queue.popleft()
            if current in downstream:
                continue
            downstream.add(current)

            # Find all tasks that depend on current
            for task, deps in dag.dependencies.items():
                if current in deps and task not in downstream:
                    queue.append(task)

        downstream.discard(task_id)  # Remove the original task
        return downstream

    @staticmethod
    def get_upstream_tasks(dag: DAG, task_id: str) -> set[str]:
        """
        Get all tasks upstream of a given task.

        Args:
            dag: DAG to analyze
            task_id: Task ID to find upstream tasks for

        Returns:
            Set of task IDs upstream of the given task
        """
        upstream = set()
        queue = deque([task_id])
        visited = set()

        while queue:
            current = queue.popleft()
            if current in visited:
                continue
            visited.add(current)

            deps = dag.dependencies.get(current, [])
            upstream.update(deps)

            for dep_id in deps:
                if dep_id not in visited:
                    queue.append(dep_id)

        upstream.discard(task_id)  # Remove the original task
        return upstream

    @staticmethod
    def find_root_tasks(dag: DAG) -> list[str]:
        """
        Find all root tasks (tasks with no dependencies).

        Args:
            dag: DAG to analyze

        Returns:
            List of root task IDs sorted alphabetically
        """
        root_tasks = [
            task_id
            for task_id, deps in dag.dependencies.items()
            if not deps
        ]
        return sorted(root_tasks)

    @staticmethod
    def find_leaf_tasks(dag: DAG) -> list[str]:
        """
        Find all leaf tasks (tasks that nothing depends on).

        Args:
            dag: DAG to analyze

        Returns:
            List of leaf task IDs sorted alphabetically
        """
        # Build reverse dependencies
        dependents: dict[str, list[str]] = {task_id: [] for task_id in dag.tasks}

        for task_id, deps in dag.dependencies.items():
            for dep_id in deps:
                dependents[dep_id].append(task_id)

        # Leaf tasks have no dependents
        leaf_tasks = [
            task_id for task_id, deps in dependents.items() if not deps
        ]
        return sorted(leaf_tasks)

    @staticmethod
    def is_lineage_path(dag: DAG, from_task: str, to_task: str) -> bool:
        """
        Check if there's a path from from_task to to_task.

        Args:
            dag: DAG to analyze
            from_task: Starting task
            to_task: Ending task

        Returns:
            True if to_task is downstream of from_task
        """
        downstream = DependencyResolver.get_downstream_tasks(dag, from_task)
        return to_task in downstream

    @staticmethod
    def count_critical_path_length(dag: DAG) -> int:
        """
        Calculate the length of the critical path (longest path in the DAG).

        Useful for estimating DAG run time.

        Args:
            dag: DAG to analyze

        Returns:
            Number of tasks in the longest path
        """
        # Use execution levels - critical path length is max level + 1
        levels = DependencyResolver.resolve(dag)
        return len(levels) if levels else 1
