"""CLI for infra-event-outbox-pattern."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys

from . import __version__
from .core import OutboxRelay, OutboxStore


def build_parser():
    p = argparse.ArgumentParser(
        prog="infra-event-outbox-pattern",
        description="Demonstrate transactional outbox publishing.",
    )
    sub = p.add_subparsers(dest="command", required=True)
    create = sub.add_parser("create-order", help="write an order and outbox event atomically")
    create.add_argument("--order-id", required=True)
    create.add_argument("--total-cents", type=int, required=True)
    create.add_argument("--database-url", default="sqlite:///:memory:")
    relay = sub.add_parser("relay", help="publish pending events to stdout")
    relay.add_argument("--database-url", default="sqlite:///:memory:")
    relay.add_argument("--limit", type=int, default=100)
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        store = OutboxStore(args.database_url)
        if args.command == "create-order":
            event_id = store.write_order_with_event(args.order_id, args.total_cents)
            print(
                json.dumps(
                    {"order_id": args.order_id, "event_id": event_id, "counts": store.counts()}
                )
            )
            return 0

        async def publisher(event):
            print(json.dumps({"published": event["id"], "type": event["event_type"]}))

        result = asyncio.run(OutboxRelay(store, publisher).publish_pending(limit=args.limit))
        print(json.dumps(result.to_dict()))
        return 0
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
