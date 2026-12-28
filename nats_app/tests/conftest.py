from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest
from nats.js.api import StorageType

import nats_app as ncli
from nats_app.tasks_queue import TaskQueue

from .mock import MockClient


@pytest.fixture
async def nc():
    with patch("nats_app.app.NATS", new=MockClient):
        _nats = ncli.NATSApp(url=["nats://127.0.0.1:4220"])
        yield _nats


@pytest.fixture
def mock_nc():
    """Fixture to mock the NATS connection."""
    nc = MagicMock()
    nc._jetstream_configs = []
    nc.js_pull_subscribe = Mock()
    nc.publish = AsyncMock()
    return nc


@pytest.fixture
def task_queue():
    """Fixture to create a TaskQueue instance."""
    return TaskQueue(
        subjects=["test.subject.*"],
        stream_name="test_stream",
        storage=StorageType.MEMORY,
    )
