"""
DAG parser for both Python decorator API and YAML/JSON configuration.

Supports two ways to define DAGs:
1. Python decorators (Pythonic, flexible)
2. YAML/JSON (declarative, cloud-native)
"""

import importlib
import json
import sys
from pathlib import Path
from typing import Any, Callable, Optional

import yaml

from flowforge.domain.models.core import DAG, Task, TaskTriggerType


class DagParseError(Exception):
    """Raised when DAG parsing fails."""

    pass


class PythonDagParser:
    """Parser for Python decorator-based DAG definitions."""

    def __init__(self) -> None:
        """Initialize the parser."""
        self.dag_registry: dict[str, DAG] = {}

    @staticmethod
    def parse_module(module_path: str) -> dict[str, DAG]:
        """
        Parse a Python module and extract DAGs.

        Args:
            module_path: Python module path (e.g., 'dags.my_dag_module')

        Returns:
            Dictionary of parsed DAGs

        Raises:
            DagParseError: If module cannot be imported or parsed
        """
        try:
            # Import the module dynamically
            parts = module_path.rsplit(".", 1)
            if len(parts) == 2:
                module_name, class_or_func_name = parts
                module = importlib.import_module(module_name)
                # Get the DAG builder function/class
                dag_builder = getattr(module, class_or_func_name)
            else:
                module = importlib.import_module(module_path)
                dag_builder = None

            dags: dict[str, DAG] = {}

            if dag_builder:
                # Execute the DAG builder function
                if callable(dag_builder):
                    result = dag_builder()
                    if result:
                        dags[result.dag_id] = result
            else:
                # Look for all DAG objects in the module
                for name in dir(module):
                    obj = getattr(module, name)
                    if isinstance(obj, DAG):
                        dags[obj.dag_id] = obj

            return dags
        except (ImportError, AttributeError, ValueError) as e:
            raise DagParseError(f"Failed to parse module '{module_path}': {e}")

    @staticmethod
    def parse_file(file_path: str) -> dict[str, DAG]:
        """
        Parse a Python file and extract DAGs.

        Args:
            file_path: Path to Python file

        Returns:
            Dictionary of parsed DAGs

        Raises:
            DagParseError: If file cannot be read or parsed
        """
        path = Path(file_path)
        if not path.exists():
            raise DagParseError(f"File not found: {file_path}")

        # Add the file's directory to sys.path temporarily
        parent_dir = str(path.parent.absolute())
        if parent_dir not in sys.path:
            sys.path.insert(0, parent_dir)

        try:
            # Execute the file and collect DAG objects
            namespace: dict[str, Any] = {}
            with open(path) as f:
                code = f.read()

            exec(code, namespace)

            dags: dict[str, DAG] = {}
            for name, obj in namespace.items():
                if isinstance(obj, DAG):
                    dags[obj.dag_id] = obj

            return dags
        except Exception as e:
            raise DagParseError(f"Failed to parse file '{file_path}': {e}")
        finally:
            if parent_dir in sys.path:
                sys.path.remove(parent_dir)


class YamlDagParser:
    """Parser for YAML-based DAG definitions."""

    @staticmethod
    def parse_file(file_path: str) -> dict[str, DAG]:
        """
        Parse a YAML file containing DAG definitions.

        Args:
            file_path: Path to YAML file

        Returns:
            Dictionary of parsed DAGs

        Raises:
            DagParseError: If file cannot be read or is invalid
        """
        path = Path(file_path)
        if not path.exists():
            raise DagParseError(f"File not found: {file_path}")

        try:
            with open(path) as f:
                data = yaml.safe_load(f)

            if not data:
                raise DagParseError("YAML file is empty")

            # Handle single DAG or multiple DAGs
            dag_configs = data if isinstance(data, list) else [data]

            dags: dict[str, DAG] = {}
            for config in dag_configs:
                dag = YamlDagParser._parse_dag_config(config)
                dags[dag.dag_id] = dag

            return dags
        except yaml.YAMLError as e:
            raise DagParseError(f"Invalid YAML syntax in '{file_path}': {e}")
        except Exception as e:
            raise DagParseError(f"Failed to parse YAML file '{file_path}': {e}")

    @staticmethod
    def parse_string(yaml_content: str) -> dict[str, DAG]:
        """
        Parse a YAML string containing DAG definitions.

        Args:
            yaml_content: YAML string content

        Returns:
            Dictionary of parsed DAGs

        Raises:
            DagParseError: If YAML is invalid
        """
        try:
            data = yaml.safe_load(yaml_content)

            if not data:
                raise DagParseError("YAML content is empty")

            dag_configs = data if isinstance(data, list) else [data]

            dags: dict[str, DAG] = {}
            for config in dag_configs:
                dag = YamlDagParser._parse_dag_config(config)
                dags[dag.dag_id] = dag

            return dags
        except yaml.YAMLError as e:
            raise DagParseError(f"Invalid YAML syntax: {e}")
        except Exception as e:
            raise DagParseError(f"Failed to parse YAML: {e}")

    @staticmethod
    def _parse_dag_config(config: dict[str, Any]) -> DAG:
        """Parse a single DAG configuration."""
        dag_id = config.get("dag_id")
        if not dag_id:
            raise DagParseError("DAG configuration must have 'dag_id'")

        dag = DAG(
            dag_id=dag_id,
            description=config.get("description", ""),
            schedule_cron=config.get("schedule"),
            is_active=config.get("is_active", True),
            default_retries=config.get("default_retries", 2),
            max_concurrent_runs=config.get("max_concurrent_runs", 1),
            timeout_seconds=config.get("timeout_seconds"),
            owner=config.get("owner", "airflow"),
            tags=config.get("tags", []),
        )

        # Parse tasks
        tasks_config = config.get("tasks", [])
        if not isinstance(tasks_config, list):
            raise DagParseError("'tasks' must be a list")

        task_ids = set()
        for task_config in tasks_config:
            task = YamlDagParser._parse_task_config(task_config, dag.default_retries)
            if task.task_id in task_ids:
                raise DagParseError(f"Duplicate task_id: {task.task_id}")
            task_ids.add(task.task_id)
            dag.add_task(task)

        # Parse dependencies
        for task_config in tasks_config:
            task_id = task_config.get("id")
            depends_on = task_config.get("depends_on", [])

            if isinstance(depends_on, str):
                depends_on = [depends_on]

            for dep_id in depends_on:
                dag.add_dependency(task_id, dep_id)

        return dag

    @staticmethod
    def _parse_task_config(config: dict[str, Any], default_retries: int) -> Task:
        """Parse a single task configuration."""
        task_id = config.get("id")
        if not task_id:
            raise DagParseError("Task configuration must have 'id'")

        task_type = config.get("type", "python")

        task = Task(
            task_id=task_id,
            task_type=task_type,
            callable_ref=config.get("callable"),
            params=config.get("params", {}),
            retries=config.get("retries", default_retries),
            timeout_seconds=config.get("timeout_seconds"),
            priority=config.get("priority", 5),
        )

        return task


class JsonDagParser:
    """Parser for JSON-based DAG definitions."""

    @staticmethod
    def parse_file(file_path: str) -> dict[str, DAG]:
        """
        Parse a JSON file containing DAG definitions.

        Args:
            file_path: Path to JSON file

        Returns:
            Dictionary of parsed DAGs

        Raises:
            DagParseError: If file cannot be read or is invalid
        """
        path = Path(file_path)
        if not path.exists():
            raise DagParseError(f"File not found: {file_path}")

        try:
            with open(path) as f:
                data = json.load(f)

            if not data:
                raise DagParseError("JSON file is empty")

            # Handle single DAG or multiple DAGs
            dag_configs = data if isinstance(data, list) else [data]

            dags: dict[str, DAG] = {}
            for config in dag_configs:
                dag = YamlDagParser._parse_dag_config(config)  # Reuse YAML parser
                dags[dag.dag_id] = dag

            return dags
        except json.JSONDecodeError as e:
            raise DagParseError(f"Invalid JSON syntax in '{file_path}': {e}")
        except Exception as e:
            raise DagParseError(f"Failed to parse JSON file '{file_path}': {e}")

    @staticmethod
    def parse_string(json_content: str) -> dict[str, DAG]:
        """
        Parse a JSON string containing DAG definitions.

        Args:
            json_content: JSON string content

        Returns:
            Dictionary of parsed DAGs

        Raises:
            DagParseError: If JSON is invalid
        """
        try:
            data = json.loads(json_content)

            if not data:
                raise DagParseError("JSON content is empty")

            dag_configs = data if isinstance(data, list) else [data]

            dags: dict[str, DAG] = {}
            for config in dag_configs:
                dag = YamlDagParser._parse_dag_config(config)
                dags[dag.dag_id] = dag

            return dags
        except json.JSONDecodeError as e:
            raise DagParseError(f"Invalid JSON syntax: {e}")
        except Exception as e:
            raise DagParseError(f"Failed to parse JSON: {e}")


class DagFactory:
    """Factory for creating DAGs using Python decorator API."""

    @staticmethod
    def dag(
        dag_id: str,
        description: str = "",
        schedule: Optional[str] = None,
        retries: int = 2,
        max_concurrent_runs: int = 1,
        timeout_seconds: Optional[int] = None,
        owner: str = "airflow",
        tags: Optional[list[str]] = None,
    ) -> Callable[[Callable[[], None]], DAG]:
        """
        Decorator to define a DAG.

        Usage:
            @dag(dag_id="my_dag", schedule="0 * * * *")
            def my_pipeline():
                task_a = PythonTask(task_id="extract", callable=extract_func)
                task_b = PythonTask(task_id="load", callable=load_func)
                task_a >> task_b
                return task_a  # Return root task(s)
        """

        def decorator(func: Callable[[], None]) -> DAG:
            dag_obj = DAG(
                dag_id=dag_id,
                description=description,
                schedule_cron=schedule,
                default_retries=retries,
                max_concurrent_runs=max_concurrent_runs,
                timeout_seconds=timeout_seconds,
                owner=owner,
                tags=tags or [],
            )

            # Execute the decoration function to collect tasks
            # This would be enhanced based on how tasks are built
            # For now, we return the DAG object
            return dag_obj

        return decorator


# Shorthand for common parsers
def parse_dag_from_file(file_path: str) -> dict[str, DAG]:
    """
    Parse a DAG from file (auto-detect format).

    Supports .py, .yaml, .yml, .json files.

    Args:
        file_path: Path to DAG definition file

    Returns:
        Dictionary of parsed DAGs

    Raises:
        DagParseError: If file cannot be parsed
    """
    path = Path(file_path)

    if path.suffix == ".py":
        return PythonDagParser.parse_file(file_path)
    elif path.suffix in (".yaml", ".yml"):
        return YamlDagParser.parse_file(file_path)
    elif path.suffix == ".json":
        return JsonDagParser.parse_file(file_path)
    else:
        raise DagParseError(f"Unsupported file format: {path.suffix}")
