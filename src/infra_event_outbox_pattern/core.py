"""Transactional outbox relay guaranteeing at-least-once publishing."""

from __future__ import annotations

import json
import threading
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from sqlalchemy import Column, Integer, String, Text, create_engine
from sqlalchemy.orm import declarative_base, sessionmaker
from sqlalchemy.pool import StaticPool

Base = declarative_base()


class OutboxEvent(Base):
    __tablename__ = "outbox_events"
    id = Column(String, primary_key=True)
    aggregate_type = Column(String, nullable=False, index=True)
    aggregate_id = Column(String, nullable=False, index=True)
    event_type = Column(String, nullable=False)
    payload = Column(Text, nullable=False)
    status = Column(String, nullable=False, default="pending", index=True)
    attempts = Column(Integer, nullable=False, default=0)
    last_error = Column(String, nullable=False, default="")
    created_at = Column(Integer, nullable=False)
    published_at = Column(Integer)


class OrderAccount(Base):
    __tablename__ = "orders"
    id = Column(String, primary_key=True)
    total_cents = Column(Integer, nullable=False)
    status = Column(String, nullable=False, default="created")


Publisher = Callable[[dict[str, Any]], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class RelayResult:
    published: int
    failed: int
    dead_lettered: int

    def to_dict(self):
        return {
            "published": self.published,
            "failed": self.failed,
            "dead_lettered": self.dead_lettered,
        }


class OutboxStore:
    def __init__(self, database_url="sqlite:///:memory:"):
        kwargs = {}
        if database_url == "sqlite:///:memory:":
            kwargs = {"connect_args": {"check_same_thread": False}, "poolclass": StaticPool}
        self.engine = create_engine(database_url, **kwargs)
        Base.metadata.create_all(self.engine)
        self._factory = sessionmaker(bind=self.engine)
        self._lock = threading.Lock()

    def session(self):
        return self._factory()

    def write_order_with_event(
        self, order_id, total_cents, event_type="order.created", payload_extra=None
    ):
        event_id = uuid.uuid4().hex
        now = int(time.time())
        payload = {"order_id": order_id, "total_cents": int(total_cents), **(payload_extra or {})}
        with self._lock, self.session() as session:
            session.add(OrderAccount(id=order_id, total_cents=int(total_cents)))
            session.add(
                OutboxEvent(
                    id=event_id,
                    aggregate_type="order",
                    aggregate_id=order_id,
                    event_type=event_type,
                    payload=json.dumps(payload),
                    status="pending",
                    created_at=now,
                )
            )
            session.commit()
        return event_id

    def pending_events(self, limit=100):
        with self.session() as session:
            rows = (
                session.query(OutboxEvent)
                .filter(OutboxEvent.status == "pending")
                .order_by(OutboxEvent.created_at.asc(), OutboxEvent.id.asc())
                .limit(int(limit))
                .all()
            )
            return [self._to_dict(row) for row in rows]

    def _to_dict(self, row):
        return {
            "id": row.id,
            "aggregate_type": row.aggregate_type,
            "aggregate_id": row.aggregate_id,
            "event_type": row.event_type,
            "payload": json.loads(row.payload),
            "status": row.status,
            "attempts": row.attempts,
            "last_error": row.last_error,
            "created_at": row.created_at,
            "published_at": row.published_at,
        }

    def mark_published(self, event_id):
        with self._lock, self.session() as session:
            row = session.get(OutboxEvent, event_id)
            if row:
                row.status = "published"
                row.published_at = int(time.time())
                session.commit()

    def mark_failed(self, event_id, error, max_attempts=5):
        with self._lock, self.session() as session:
            row = session.get(OutboxEvent, event_id)
            if not row:
                return "missing"
            row.attempts += 1
            row.last_error = str(error)
            row.status = "dead_letter" if row.attempts >= int(max_attempts) else "pending"
            session.commit()
            return row.status

    def counts(self):
        with self.session() as session:
            rows = session.query(OutboxEvent.status).all()
        result = {}
        for (status,) in rows:
            result[status] = result.get(status, 0) + 1
        return result


class OutboxRelay:
    def __init__(self, store, publisher, max_attempts=5):
        self.store = store
        self.publisher = publisher
        self.max_attempts = int(max_attempts)

    async def publish_pending(self, limit=100):
        published = 0
        failed = 0
        dead = 0
        for event in self.store.pending_events(limit=limit):
            try:
                await self.publisher(event)
            except Exception as exc:
                status = self.store.mark_failed(event["id"], exc, self.max_attempts)
                failed += 1
                if status == "dead_letter":
                    dead += 1
                continue
            self.store.mark_published(event["id"])
            published += 1
        return RelayResult(published, failed, dead)
