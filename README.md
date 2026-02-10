# DataHub Metadata Actions Pipeline

> Event-driven automation framework that reacts to real-time metadata changes in DataHub via Kafka.

## Overview

### What is this?

The DataHub Metadata Actions Pipeline is a configurable framework for building automated responses to metadata changes in [DataHub](https://datahubproject.io/). When metadata events occur -- such as a tag being added, an owner changing, or a schema being modified -- the pipeline consumes these events from Kafka and executes user-defined actions like sending notifications, calling webhooks, or logging changes.

### Why use this?

Without this pipeline, you would need to manually monitor DataHub for changes or build custom Kafka consumers from scratch. This framework provides a declarative YAML-based configuration system that handles the event consumption, filtering, and retry logic for you, so you can focus on the action logic.

### When to use this?

Use this when you need to automate responses to metadata changes in DataHub:

**Example use cases:**
- Send a Slack notification when a dataset is deprecated
- Trigger data quality checks when schema metadata changes
- Synchronize tags or ownership to external systems via webhooks
- Audit and log specific types of metadata changes for compliance
- Enforce governance policies by reacting to tag or term additions in real time

---

## Quick Start

### Prerequisites

- Python 3.10+
- A running DataHub instance with Kafka (for production use)
- No additional infrastructure needed for the demo

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-datahub-project-datahub-metadata-actions-pipeline.git
cd workflow-datahub-project-datahub-metadata-actions-pipeline
pip install -r requirements.txt
```

### Run the Demo (no Kafka required)

```bash
python scripts/demo.py
```

This runs sample events through the pipeline to demonstrate filtering and action execution.

### Run with Kafka

```bash
python scripts/run_pipeline.py --config config/examples/hello_world.yaml
```

---

## Project Structure

```
workflow-datahub-project-datahub-metadata-actions-pipeline/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── examples/
│       ├── hello_world.yaml            # Simplest pipeline: log all entity changes
│       ├── tag_notification.yaml       # Send webhooks on tag changes
│       └── schema_change_monitor.yaml  # Monitor schema metadata changes
├── src/
│   ├── events/                         # Event types and serialization
│   │   ├── event.py                    # Abstract Event base class
│   │   ├── event_envelope.py           # EventEnvelope container
│   │   └── event_registry.py           # Event type registry + concrete types
│   ├── sources/                        # Event sources (where events come from)
│   │   ├── event_source.py             # Abstract EventSource base class
│   │   └── kafka_event_source.py       # Kafka consumer implementation
│   ├── transforms/                     # Event transformers and filters
│   │   ├── transformer.py              # Abstract Transformer base class
│   │   └── filter_transformer.py       # Built-in filter by type and body
│   ├── actions/                        # Action plugins (what happens on events)
│   │   ├── action.py                   # Abstract Action base class
│   │   ├── hello_world_action.py       # Print events to console
│   │   └── webhook_action.py           # POST events to HTTP endpoint
│   ├── pipeline/                       # Pipeline orchestration
│   │   ├── pipeline_config.py          # YAML config dataclasses
│   │   ├── pipeline.py                 # Core pipeline: source → transform → action
│   │   ├── pipeline_factory.py         # Wires components from config
│   │   └── pipeline_manager.py         # Concurrent multi-pipeline manager
│   └── utils/
│       └── config_loader.py            # YAML loading with env var expansion
├── scripts/
│   ├── run_pipeline.py                 # Main entry point for production use
│   └── demo.py                         # Interactive demo with sample events
└── tests/
    └── test_pipeline.py                # Unit tests for core components
```

**Why this structure?** The codebase follows an event-driven pipeline architecture with clear separation of concerns. Events, sources, transforms, and actions are isolated into their own packages, mirroring the DataHub Actions Framework's plugin architecture. This makes it straightforward to add new event types, sources, or actions without modifying the pipeline core.

---

## Configuration

Pipelines are defined in YAML files with six components:

```yaml
name: "my_pipeline"          # Unique identifier (also used as Kafka consumer group)
enabled: true                 # Enable/disable without deleting

source:                       # Where events come from
  type: "kafka"
  config:
    connection:
      bootstrap: "localhost:9092"
      schema_registry_url: "http://localhost:8081"

filter:                       # Which events to process
  event_type: "EntityChangeEvent_v1"
  event:
    category: "TAG"           # Only TAG changes

action:                       # What to do with matching events
  type: "hello_world"
  config:
    to_upper: false

options:                      # Error handling
  retry_count: 3
  failure_mode: "CONTINUE"    # CONTINUE or THROW
  failed_events_dir: "/tmp/logs/datahub/actions"
```

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `name` | Pipeline identifier and Kafka consumer group | (required) |
| `enabled` | Whether the pipeline should run | `true` |
| `source.type` | Event source type | `kafka` |
| `source.config.connection.bootstrap` | Kafka broker address | `localhost:9092` |
| `filter.event_type` | Event type(s) to accept | (all events) |
| `filter.event` | Body-level field matching | (no body filter) |
| `action.type` | Action plugin to execute | (required) |
| `options.retry_count` | Retries per event on failure | `0` |
| `options.failure_mode` | `CONTINUE` (skip) or `THROW` (stop) | `CONTINUE` |
| `options.failed_events_dir` | Dead-letter log directory | `/tmp/logs/datahub/actions` |

### Environment Variables

String values in YAML configs support `${VAR}` and `${VAR:-default}` syntax:

```yaml
source:
  config:
    connection:
      bootstrap: "${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"
```

---

## Detailed Usage

### Step-by-Step Guide

**Step 1: Install the framework**

```bash
pip install -r requirements.txt
```

For production with Kafka, ensure `confluent-kafka` is installed. The demo works without it.

**Step 2: Create a pipeline config**

Copy one of the examples in `config/examples/` and modify it for your use case.

**Step 3: Configure event filtering**

Set `filter.event_type` to one of:
- `EntityChangeEvent_v1` -- High-level entity changes (tag add, owner change, deprecation)
- `MetadataChangeLogEvent_v1` -- Raw aspect-level changes (any metadata mutation)

Optionally filter by event body fields:

```yaml
filter:
  event_type: "EntityChangeEvent_v1"
  event:
    category: "TAG"           # Only tag changes
    operation: "ADD"          # Only additions
```

**Step 4: Choose or build an action**

Built-in actions:
- `hello_world` -- Prints events to stdout (testing/debugging)
- `webhook` -- POSTs event JSON to an HTTP URL

To create a custom action, subclass `src.actions.action.Action` and implement:
- `create(config_dict)` -- Factory method
- `act(event)` -- Handler for each event
- `close()` -- Cleanup

**Step 5: Run the pipeline**

```bash
# Single pipeline
python scripts/run_pipeline.py --config config/examples/hello_world.yaml

# Multiple concurrent pipelines
python scripts/run_pipeline.py \
  -c config/examples/hello_world.yaml \
  -c config/examples/tag_notification.yaml

# Debug mode
python scripts/run_pipeline.py --config config/examples/hello_world.yaml --debug
```

### Event Types

| Event Type | Description | Key Fields |
|-----------|-------------|------------|
| `EntityChangeEvent_v1` | Entity-level changes | `entityType`, `entityUrn`, `category`, `operation`, `modifier` |
| `MetadataChangeLogEvent_v1` | Aspect-level mutations | `entityType`, `entityUrn`, `changeType`, `aspectName`, `aspect` |

### Failure Handling

Failed events are written to a dead-letter log at `{failed_events_dir}/{pipeline_name}/failed_events.log` as newline-delimited JSON. Two failure modes are available:

- **CONTINUE**: Log the failure and move on to the next event (default)
- **THROW**: Stop the pipeline after exhausting retries

---

## Development

### Running Tests

```bash
pytest tests/ -v
```

### Creating a Custom Action

```python
from src.actions.action import Action
from src.events.event_envelope import EventEnvelope

class MyCustomAction(Action):
    @classmethod
    def create(cls, config_dict: dict) -> "MyCustomAction":
        return cls()

    def act(self, event: EventEnvelope) -> None:
        # Your logic here
        print(f"Processing: {event.event_type}")

    def close(self) -> None:
        pass
```

Register it in `src/pipeline/pipeline_factory.py`:

```python
ACTION_REGISTRY["my_custom"] = MyCustomAction
```

Then reference it in your YAML config:

```yaml
action:
  type: "my_custom"
```

---

## References

- [DataHub Actions Framework documentation](https://datahubproject.io/docs/actions)
- [DataHub project repository](https://github.com/datahub-project/datahub)
- [DataHub Actions source code](https://github.com/datahub-project/datahub/tree/master/datahub-actions)

---

## License

Apache License 2.0
