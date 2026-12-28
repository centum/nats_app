import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from nats.aio import subscription
from nats.aio.client import Callback
from nats.js import api, client


@dataclass
class SubscriptionMeta:
    subject: str
    queue: str = ""
    handler: Callable[[Any], Awaitable[None]] | None = None
    future: asyncio.Future | None = None
    max_msgs: int = 0
    pending_msgs_limit: int = subscription.DEFAULT_SUB_PENDING_MSGS_LIMIT
    pending_bytes_limit: int = subscription.DEFAULT_SUB_PENDING_BYTES_LIMIT


@dataclass
class PushSubscriptionMeta:
    subject: str
    queue: str | None = None
    cb: Callback | None = None
    durable: str | None = None
    stream: str | None = None
    config: api.ConsumerConfig | None = None
    manual_ack: bool = False
    ordered_consumer: bool = False
    idle_heartbeat: float | None = None
    flow_control: bool = False
    pending_msgs_limit: int = client.DEFAULT_JS_SUB_PENDING_MSGS_LIMIT
    pending_bytes_limit: int = client.DEFAULT_JS_SUB_PENDING_BYTES_LIMIT
    deliver_policy: api.DeliverPolicy | None = None
    headers_only: bool | None = None
    inactive_threshold: float | None = None


@dataclass
class PullSubscriptionMeta:
    handler: Callback
    subject: str
    durable: str | None = None
    stream: str | None = None
    config: api.ConsumerConfig | None = None
    pending_msgs_limit: int = client.DEFAULT_JS_SUB_PENDING_MSGS_LIMIT
    pending_bytes_limit: int = client.DEFAULT_JS_SUB_PENDING_BYTES_LIMIT
    inbox_prefix: bytes = api.INBOX_PREFIX
    # fetch
    batch: int = (1,)
    timeout: float | None = (None,)
    heartbeat: float | None = None
