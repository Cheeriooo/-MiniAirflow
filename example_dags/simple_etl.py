"""
Example DAG: Simple ETL Pipeline

This demonstrates:
- Linear dependency chain
- DAG definition using domain models directly (programmatic API)
"""

from flowforge.domain.models.core import DAG, Task


def create_simple_etl_dag() -> DAG:
    """Create a simple ETL pipeline DAG."""
    dag = DAG(
        dag_id="simple_etl",
        description="Simple ETL pipeline: extract data → transform → load",
        schedule_cron="0 2 * * *",  # Daily at 2 AM
        default_retries=2,
        max_concurrent_runs=1,
        timeout_seconds=3600,
        owner="data_team",
        tags=["etl", "daily"],
    )

    # Define tasks
    extract = Task(
        task_id="extract_data",
        task_type="python",
        callable_ref="dags.etl_tasks.extract_data",
        params={"source": "api.example.com"},
        retries=3,
        timeout_seconds=600,
        priority=1,  # High priority
    )

    transform = Task(
        task_id="transform_data",
        task_type="python",
        callable_ref="dags.etl_tasks.transform_data",
        params={"schema": "v2"},
        retries=2,
        timeout_seconds=1200,
        priority=5,
    )

    load = Task(
        task_id="load_to_db",
        task_type="python",
        callable_ref="dags.etl_tasks.load_data",
        params={"target_table": "events"},
        retries=1,
        timeout_seconds=1800,
        priority=5,
    )

    notify = Task(
        task_id="send_notification",
        task_type="python",
        callable_ref="dags.etl_tasks.notify_completion",
        params={"channel": "slack"},
        priority=10,  # Low priority
    )

    # Add tasks to DAG
    dag.add_task(extract)
    dag.add_task(transform)
    dag.add_task(load)
    dag.add_task(notify)

    # Define dependencies: extract -> transform -> load -> notify
    dag.add_dependency("transform_data", "extract_data")
    dag.add_dependency("load_to_db", "transform_data")
    dag.add_dependency("send_notification", "load_to_db")

    return dag


# For use with the Python parser
simple_etl = create_simple_etl_dag()
