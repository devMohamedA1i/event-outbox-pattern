import asyncio

from infra_event_outbox_pattern import OutboxRelay, OutboxStore
from infra_event_outbox_pattern.cli import build_parser


def test_atomic_write_and_publish():
    store = OutboxStore()
    event_id = store.write_order_with_event("order-1", 2500)
    pending = store.pending_events()
    assert pending[0]["id"] == event_id
    published = []

    async def publisher(event):
        published.append(event)

    result = asyncio.run(OutboxRelay(store, publisher).publish_pending())
    assert result.published == 1
    assert published[0]["payload"]["total_cents"] == 2500
    assert store.counts() == {"published": 1}


def test_failure_retries_then_dead_letter():
    store = OutboxStore()
    store.write_order_with_event("order-1", 100)

    async def bad(event):
        raise RuntimeError("broker down")

    relay = OutboxRelay(store, bad, max_attempts=2)
    first = asyncio.run(relay.publish_pending())
    assert first.failed == 1 and first.dead_lettered == 0
    second = asyncio.run(relay.publish_pending())
    assert second.dead_lettered == 1
    assert store.counts() == {"dead_letter": 1}


def test_cli_parser():
    args = build_parser().parse_args(["relay"])
    assert args.limit == 100
