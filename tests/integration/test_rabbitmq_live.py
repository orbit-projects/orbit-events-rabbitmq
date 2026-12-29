"""Opt-in tests against an isolated RabbitMQ vhost using the real aio-pika transport."""

from __future__ import annotations

import asyncio
import os
from typing import Any
from uuid import uuid4

import pytest
from orbit.events import Event
from pydantic import SecretStr

from orbit_events_rabbitmq import RabbitMQConfig, RabbitMQEventTransport


@pytest.mark.live
def test_publish_and_consume_event_with_rabbitmq() -> None:
    """A real broker confirms publication and delivers the event to a durable queue."""
    asyncio.run(_publish_and_consume_event())


async def _publish_and_consume_event() -> None:
    url = os.environ.get("ORBIT_RABBITMQ_URL")
    if not url:
        pytest.skip("Set ORBIT_RABBITMQ_URL to an isolated RabbitMQ vhost URL.")

    suffix = uuid4().hex
    event_name = f"orbit.integration.{suffix}"
    transport = RabbitMQEventTransport(
        RabbitMQConfig(
            url=SecretStr(url),
            exchange=f"orbit.integration.{suffix}",
            queue_prefix=f"orbit.integration.{suffix}",
        )
    )
    received = asyncio.Event()
    messages: list[Event[Any]] = []

    async def handler(event: Event[Any]) -> None:
        messages.append(event)
        received.set()

    try:
        await transport.subscribe(event_name, handler)
        await transport.publish(Event(name=event_name, payload={"probe": suffix}))
        await asyncio.wait_for(received.wait(), timeout=15)
        assert len(messages) == 1
        assert messages[0].name == event_name
        assert messages[0].payload == {"probe": suffix}
    finally:
        await transport.close()
