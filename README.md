# infra-event-outbox-pattern

Reference Transactional Outbox implementation guaranteeing reliable event publishing without dual-writes. SQLAlchemy models run locally on SQLite and target PostgreSQL in production.

Built in Python for DevOps, application security, and backend infrastructure—container-ready, auditable, and tested offline.

## Problem

Writing to a database and publishing to a broker are two writes that cannot be atomic together. The outbox pattern stores the event in the same transaction as the aggregate, then relays it at-least-once.

## Quickstart

1. Install:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

2. Write an order and its event atomically:

```bash
 infra-event-outbox-pattern create-order --order-id order-1 --total-cents 2500
```

3. Relay pending events:

```bash
infra-event-outbox-pattern relay
```

## Architecture

`write_order_with_event` inserts the aggregate row and outbox row in one SQLAlchemy session transaction. `OutboxRelay` publishes pending rows in creation order and marks them published only after the publisher succeeds. Failures increment attempts and dead-letter at the configured maximum.

## Usage

```python
import asyncio
from infra_event_outbox_pattern import OutboxRelay, OutboxStore

store = OutboxStore("postgresql://localhost/app")
store.write_order_with_event("order-1", 2500)
asyncio.run(OutboxRelay(store, publish).publish_pending())
```

CLI commands: `create-order --order-id ID --total-cents N [--database-url URL]` and `relay [--database-url URL] [--limit N]`.

## License

Apache-2.0. See [LICENSE](LICENSE).
