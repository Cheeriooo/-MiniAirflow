# FlowForge: Distributed Task Orchestration System

A production-quality distributed task orchestration system built from scratch (without relying on Celery, Airflow, or similar frameworks). Think of it as "MiniAirflow" - a learning project that teaches distributed systems concepts through implementation.

## 🎯 Overview

FlowForge allows you to:
- Define workflows as Directed Acyclic Graphs (DAGs)
- Schedule jobs with cron expressions
- Distribute task execution across multiple workers
- Handle failures gracefully with retries and monitoring
- Visualize job runs and task dependencies

## 🏗️ Architecture

```
Client API
   ↓
┌─────────────────────────────────────┐
│     FastAPI (REST + WebSocket)      │  ← Phase 4
├─────────────────────────────────────┤
│  Scheduler Service                  │  ← Phase 2
│  (orchestrates task execution)      │
├─────────────────────────────────────┤
│  PostgreSQL    │  Redis/RabbitMQ    │  ← Data & Queue
│  (state DB)    │  (task queue)      │
├─────────────────────────────────────┤
│  Worker Pool                        │  ← Phase 3
│  (distributed execution)            │
└─────────────────────────────────────┘
```

## 📋 Phase 1: Foundation (Current)

### What's Included

1. **DAG Engine**
   - Domain models for DAGs, Tasks, DAGRuns, TaskInstances
   - Support for Python programmatic API
   - YAML/JSON configuration format
   - Cycle detection using DFS
   - Topological sort dependency resolver

2. **State Machine**
   - Valid state transitions for DAGRun and TaskInstance
   - Prevents invalid state sequences
   - Clear error messages for invalid transitions

3. **Database Models (SQLAlchemy)**
   - 8 core tables with proper indexes
   - Foreign key relationships
   - Support for versioning and audit trails

4. **Comprehensive Tests**
   - >90% coverage of core functionality
   - Tests for all validators, parsers, and resolvers
   - Example test cases for complex patterns

### Example DAGs

See `example_dags/` for:
- `simple_etl.py` - Python API example
- `parallel_processing.yaml` - Fan-out/fan-in pattern
- `diamond_dependency.yaml` - Diamond pattern
- `complex_ml_pipeline.json` - Complex workflow

## 🚀 Quick Start

### Prerequisites
- Python 3.12+
- Docker & Docker Compose (optional, for PostgreSQL)
- pip

### Installation

```bash
# Clone the repo
cd flowforge

# Install dependencies
pip install -e ".[dev]"

# Start PostgreSQL (using Docker Compose)
docker-compose up -d

# Run tests
pytest tests/unit/test_phase1_core.py -v

# Check coverage
pytest tests/ --cov=src/flowforge --cov-report=html
```

### Using the DAG Engine

```python
from flowforge.domain.models.core import DAG, Task
from flowforge.domain.services.dag_validator import DagValidator
from flowforge.domain.services.dependency_resolver import DependencyResolver

# Create a DAG
dag = DAG(dag_id="my_pipeline", schedule_cron="0 2 * * *")

# Add tasks
task1 = Task(task_id="extract", task_type="python")
task2 = Task(task_id="transform", task_type="python")
task3 = Task(task_id="load", task_type="python")

dag.add_task(task1)
dag.add_task(task2)
dag.add_task(task3)

# Define dependencies
dag.add_dependency("transform", "extract")
dag.add_dependency("load", "transform")

# Validate
DagValidator.validate(dag)  # Raises if invalid

# Get execution plan
levels = DependencyResolver.resolve(dag)
for level in levels:
    print(f"Level {level.level}: {level.task_ids}")
# Output:
# Level 0: ['extract']
# Level 1: ['transform']
# Level 2: ['load']

# Get ready tasks
ready_tasks = DependencyResolver.get_ready_tasks(dag, completed_tasks=set())
print(ready_tasks)  # ['extract']
```

### Parsing DAGs from YAML/JSON

```python
from flowforge.domain.services.dag_parser import YamlDagParser, JsonDagParser
from flowforge.domain.services.dag_validator import DagValidator

# From YAML file
dags = YamlDagParser.parse_file("example_dags/parallel_processing.yaml")

# From YAML string
yaml_content = """
dag_id: my_dag
description: My workflow
schedule: "0 * * * *"
tasks:
  - id: task1
    type: python
    callable: my_tasks.func1
  - id: task2
    type: python
    callable: my_tasks.func2
    depends_on: [task1]
"""
dags = YamlDagParser.parse_string(yaml_content)

# From JSON
dags = JsonDagParser.parse_file("example_dags/complex_ml_pipeline.json")

# Validate
for dag in dags.values():
    DagValidator.validate(dag)
```

## 🧪 Testing

Phase 1 includes comprehensive unit tests covering:

```bash
# Run all Phase 1 tests
pytest tests/unit/test_phase1_core.py -v

# Run with coverage
pytest tests/unit/test_phase1_core.py --cov=src/flowforge --cov-report=term-missing

# Run specific test
pytest tests/unit/test_phase1_core.py::TestDagValidator::test_validate_cycle_detection -v
```

### Test Coverage

- ✅ Domain models: DAG, Task, DAGRun, TaskInstance, Worker
- ✅ State transitions and validation
- ✅ DAG parsing (YAML, JSON, Python)
- ✅ Cycle detection
- ✅ Dependency resolution
- ✅ Execution planning
- ✅ Edge cases (diamond patterns, fan-out/fan-in)

## 📊 Database Schema

Use Alembic to manage migrations:

```bash
# Create initial migration
alembic revision --autogenerate -m "Initial schema"

# Apply migrations
alembic upgrade head

# Check migration status
alembic current
alembic history
```

## 🔑 Key Design Decisions

### Why Build from Scratch?

1. **Educational Value** - Learn distributed systems, state machines, DAG algorithms
2. **Simplicity** - No magic, understand every layer
3. **Control** - Optimize for your specific needs
4. **Transparency** - Clear error messages and execution flow

### Technology Choices

- **Python 3.12** - Latest stable, type hints everywhere
- **FastAPI** - Modern async framework, excellent docs
- **PostgreSQL** - Reliable, ACID compliance for state
- **SQLAlchemy** - ORM with full control
- **Redis** - Simple, fast, single-purpose queues (Phase 2)

### Architectural Patterns

1. **Layered Architecture**
   - Domain: Business logic (no dependencies)
   - Application: Orchestration (domain + infrastructure)
   - Infrastructure: DB/Queue/Messaging
   - API: FastAPI handlers

2. **State Machine Pattern**
   - Explicit state transitions
   - Prevents invalid states
   - Clear error messages

3. **DFS Cycle Detection**
   - O(V+E) complexity
   - Identifies actual cycle path
   - Better error reporting than Kahn's

4. **Topological Sort**
   - Determines execution levels
   - Identifies parallel tasks
   - Powers scheduling logic

## 📚 Project Structure

```
flowforge/
├── src/flowforge/
│   ├── domain/                 # Business logic
│   │   ├── models/
│   │   │   └── core.py         # Domain models
│   │   │   └── state_machine.py
│   │   └── services/
│   │       ├── dag_parser.py
│   │       ├── dag_validator.py
│   │       └── dependency_resolver.py
│   ├── infrastructure/         # External integrations
│   │   └── database/
│   │       ├── models.py       # SQLAlchemy ORM
│   │       └── session.py      # DB session management
│   └── application/            # Orchestration logic
├── tests/
│   └── unit/test_phase1_core.py
└── example_dags/
    ├── simple_etl.py
    ├── parallel_processing.yaml
    └── diamond_dependency.yaml
```

## 🗺️ Roadmap

- **Phase 1** ✅ Foundation (DAG engine, validators, models)
- **Phase 2** → Scheduler & Task Queue
- **Phase 3** → Distributed Worker Execution
- **Phase 4** → REST API & DAG Management
- **Phase 5** → Advanced Features (retries, priorities, versioning)
- **Phase 6** → Frontend (DAG visualizer)

## 🤝 Contributing

This is a learning project. Feel free to:
- Extend the DAG engine
- Add new task types
- Implement monitoring
- Build the frontend
- Write more examples

## 📖 Documentation

- [Architecture Decision Records](docs/adr/) - Design choices
- [Database Schema](docs/schema.md) - Table definitions
- [API Reference](docs/api.md) - Endpoint specs (Phase 4)

## ⚠️ Not Production Ready (Yet)

Phase 1 is the **foundation only**. Before using in production:
- Implement Phase 2 (scheduler, queue)
- Implement Phase 3 (worker, distributed execution)
- Add comprehensive error handling
- Add monitoring and observability
- Load test with 1000s of DAGs

## 📝 License

MIT (learning project)

---

**Built as a distributed systems learning exercise.** Each phase builds on the previous, teaching concepts like state machines, distributed algorithms, scheduling, and resilience.
