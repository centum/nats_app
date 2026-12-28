import asyncio
import json
import logging
import traceback
from typing import Annotated, Literal
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from nats.aio.msg import Msg
from nats.js.api import AckPolicy
from pydantic import BaseModel, Field, TypeAdapter, ValidationError

from nats_app.app import NATS, NATSApp
from nats_app.errors import default_error_handler, loggable_exception
from nats_app.meta import PullSubscriptionMeta
from nats_app.middlewares.common import errors_handler
from nats_app.middlewares.log import log_request
from nats_app.middlewares.validation import validate_args
from nats_app.tasks_queue import send_task_by_subject

from .mock import MockClient

SECRET = "s3cr3t"
TASK_SUBJECT = "test.subject.task"
MAX_RETRY = 2


def get_messages(caplog, level: int | None = None) -> list[str]:
    return [record.getMessage() for record in caplog.records if level is None or record.levelno == level]


def make_task_msg(data: bytes, num_delivered: int = 1) -> MagicMock:
    msg = MagicMock(data=data, subject=TASK_SUBJECT, ack=AsyncMock(), nak=AsyncMock())
    msg.metadata.num_delivered = num_delivered
    return msg


def make_task_call(task_name: str, num_delivered: int = 1, token: str | dict = SECRET) -> MagicMock:
    payload = {"task": task_name, "args": [], "kwargs": {"token": token}}
    return make_task_msg(json.dumps(payload).encode(), num_delivered)


def bind_handler(task_queue, mock_nc):
    task_queue.bind(mock_nc)
    return mock_nc.js_pull_subscribe.return_value.call_args.args[0]


class CardPayment(BaseModel):
    kind: Literal["card"]


class CashPayment(BaseModel):
    kind: Literal["cash"]


Payment = Annotated[CardPayment | CashPayment, Field(discriminator="kind")]

INVALID_ARGS = [
    pytest.param(int, SECRET, "int_parsing", id="value"),
    pytest.param(Payment, {"kind": SECRET}, "union_tag_invalid", id="union-tag"),
    pytest.param(dict[str, int], {SECRET: "x"}, "int_parsing", id="dict-key"),
]


class Unprintable:
    def __str__(self):
        raise RuntimeError("formatted")


@pytest.fixture
def mock_client():
    with patch("nats_app.app.NATS", new=MockClient):
        yield


@pytest.mark.usefixtures("mock_client")
@pytest.mark.parametrize(
    ("url", "address"),
    [
        (f"nats://user:{SECRET}@127.0.0.1:4222", "127.0.0.1:4222"),
        (f"nats://{SECRET}@127.0.0.1:4222", "127.0.0.1:4222"),
        (f"nats://user:{SECRET}@[::1]:4222", "[::1]:4222"),
        (f"ws://{SECRET}@host", "host"),
        ("nats://127.0.0.1:4222", "127.0.0.1:4222"),
    ],
)
async def test_connection_logs_show_address_without_credentials(url, address, caplog):
    caplog.set_level(logging.INFO)
    app = NATSApp(servers=[url])

    await app.connect(skip_consume=True)
    await app._nc._options["reconnected_cb"]()

    messages = get_messages(caplog)
    assert not any(SECRET in message for message in messages)
    assert f"Connected to NATS on {address}" in messages
    assert f"NATS reconnected {address}" in messages


@pytest.mark.usefixtures("mock_client")
async def test_connection_error_text_logged_at_debug_only(caplog):
    caplog.set_level(logging.DEBUG)
    app = NATSApp(servers=["nats://127.0.0.1:4222"])
    await app.connect(skip_consume=True)

    await app._nc._options["error_cb"](ValueError(SECRET))

    assert "NATS was an error: ValueError" in get_messages(caplog, logging.INFO)
    assert not any(SECRET in message for message in get_messages(caplog, logging.INFO))
    assert any(SECRET in message for message in get_messages(caplog, logging.DEBUG))


@pytest.fixture
def secret_msg():
    return Msg(_client=None, subject="rpc.subject", data=SECRET.encode())


async def return_secret(msg):
    return f"result {SECRET}"


async def raise_secret(msg):
    raise ValueError(SECRET)


async def test_log_request_hides_payload_at_info(secret_msg, caplog):
    caplog.set_level(logging.INFO)

    result = await log_request(return_secret)(secret_msg)

    assert result == f"result {SECRET}"
    messages = get_messages(caplog)
    assert not any(SECRET in message for message in messages)
    assert any(message.startswith("NATS RPC: rpc.subject took ") for message in messages)


async def test_log_request_shows_payload_at_debug(secret_msg, caplog):
    caplog.set_level(logging.DEBUG)

    await log_request(return_secret)(secret_msg)

    debug_messages = get_messages(caplog, logging.DEBUG)
    assert f"NATS RPC: rpc.subject({secret_msg.data}) -> result {SECRET}" in debug_messages


async def test_log_request_does_not_format_result_at_info(secret_msg, caplog):
    caplog.set_level(logging.INFO)
    result = Unprintable()

    async def return_unprintable(msg):
        return result

    assert await log_request(return_unprintable)(secret_msg) is result


async def test_failed_log_request_shows_payload_at_debug(secret_msg, caplog):
    caplog.set_level(logging.DEBUG)

    with pytest.raises(ValueError, match=SECRET):
        await log_request(raise_secret)(secret_msg)

    assert f"NATS RPC: rpc.subject({secret_msg.data}) -> None" in get_messages(caplog, logging.DEBUG)


async def test_log_request_hides_exception_text_in_message(secret_msg, caplog):
    caplog.set_level(logging.INFO)

    with pytest.raises(ValueError, match=SECRET):
        await log_request(raise_secret)(secret_msg)

    messages = get_messages(caplog)
    assert not any(SECRET in message for message in messages)
    assert "NATS RPC failed: rpc.subject" in messages


@pytest.mark.parametrize(("arg_type", "value", "error_type"), INVALID_ARGS)
async def test_invalid_rpc_args_hidden_in_traceback(caplog, arg_type, value, error_type):
    async def typed(token: arg_type):
        pass

    caplog.set_level(logging.INFO)
    handler = errors_handler(default_error_handler)(log_request(validate_args()(typed)))
    msg = Msg(_client=None, subject="rpc.subject", data=json.dumps({"kwargs": {"token": value}}).encode())

    response = await handler(msg)

    assert [error["type"] for error in response["errors"]] == [error_type]
    assert f"ValidationError: {error_type}" in caplog.text
    assert SECRET not in caplog.text


def raise_validation_error():
    TypeAdapter(dict[str, int]).validate_python({SECRET: "x"})


def raise_from_validation_error():
    try:
        raise_validation_error()
    except ValidationError as e:
        raise RuntimeError("wrapped") from e


def raise_while_handling_validation_error():
    try:
        raise_validation_error()
    except ValidationError:
        raise RuntimeError("wrapped")  # noqa: B904


def raise_group_with_validation_error():
    try:
        raise_from_validation_error()
    except RuntimeError as e:
        raise ExceptionGroup("group", [ValueError("other"), e]) from None  # noqa: F821 - see errors.py


@pytest.mark.parametrize(
    ("raise_error", "expected_texts"),
    [
        (raise_validation_error, []),
        (raise_from_validation_error, ["RuntimeError: wrapped", "direct cause"]),
        (raise_while_handling_validation_error, ["RuntimeError: wrapped", "During handling"]),
        (raise_group_with_validation_error, ["ExceptionGroup: group", "ValueError: other", "RuntimeError: wrapped"]),
    ],
)
def test_loggable_exception_redacts_nested_validation_errors(raise_error, expected_texts):
    with pytest.raises(Exception) as exc_info:  # noqa: B017
        raise_error()

    text = "".join(traceback.format_exception(loggable_exception(exc_info.value)))

    assert SECRET not in text
    assert "validate_python(" in text
    for expected in ["ValidationError: int_parsing", *expected_texts]:
        assert expected in text


def test_loggable_exception_handles_long_chain():
    try:
        raise_validation_error()
    except ValidationError as e:
        error = e
    for _ in range(100):
        wrapper = RuntimeError("wrapped")
        wrapper.__cause__ = wrapper.__context__ = error
        error = wrapper

    assert SECRET not in "".join(traceback.format_exception(loggable_exception(error)))


def test_loggable_exception_keeps_other_exceptions():
    error = RuntimeError("text")
    error.__cause__ = ValueError("cause")

    assert loggable_exception(error) is error


async def test_pull_handler_validation_error_hidden_in_traceback(caplog):
    fetches = iter([["msg"], asyncio.CancelledError()])

    async def fetch(**_):
        item = next(fetches)
        if isinstance(item, BaseException):
            raise item
        return item

    async def handler(msgs):
        raise_validation_error()

    js = MagicMock(pull_subscribe=AsyncMock(return_value=MagicMock(fetch=fetch, consumer_info=AsyncMock())))
    client = NATS()
    caplog.set_level(logging.INFO)

    with patch("nats_app.app.asyncio.sleep", AsyncMock()):
        await client.push_from_pull_subscribe(js, PullSubscriptionMeta(subject="s", handler=handler))
        await asyncio.wait(list(client._js_pull_subscribers_tasks))

    assert "process error" in caplog.text
    assert "ValidationError: int_parsing" in caplog.text
    assert SECRET not in caplog.text


@pytest.fixture
def echo_task(task_queue):
    @task_queue.task(subject=TASK_SUBJECT)
    async def echo(token):
        return f"result {token}"

    return echo


@pytest.fixture
def echo_batch_task(task_queue):
    @task_queue.task(subject=TASK_SUBJECT, batch=2, ack_policy=AckPolicy.ALL)
    async def echo_batch(data):
        return [d.kwargs["token"] for d in data]

    return echo_batch


@pytest.fixture
def failing_task(task_queue):
    @task_queue.task(subject=TASK_SUBJECT, max_retry=MAX_RETRY)
    async def fail(token):
        raise ValueError(token)

    return fail


@pytest.fixture
def failing_batch_task(task_queue):
    @task_queue.task(subject=TASK_SUBJECT, batch=2, ack_policy=AckPolicy.ALL, max_retry=MAX_RETRY)
    async def fail_batch(data):
        raise ValueError(data[0].kwargs["token"])

    return fail_batch


async def test_task_log_hides_params_and_result_at_info(task_queue, mock_nc, echo_task, caplog):
    caplog.set_level(logging.INFO)
    handler = bind_handler(task_queue, mock_nc)

    await handler([make_task_call(echo_task.task_name)])

    assert task_queue.tasks_processed == 1
    messages = get_messages(caplog)
    assert not any(SECRET in message for message in messages)
    assert f"call task='{echo_task.task_name}'" in messages
    assert f"finish task='{echo_task.task_name}'" in messages


async def test_task_log_shows_params_and_result_at_debug(task_queue, mock_nc, echo_task, caplog):
    caplog.set_level(logging.DEBUG)
    handler = bind_handler(task_queue, mock_nc)

    await handler([make_task_call(echo_task.task_name)])

    debug_messages = get_messages(caplog, logging.DEBUG)
    payloads = [make_task_call(echo_task.task_name).data]
    assert f"call task='{echo_task.task_name}'({payloads})" in debug_messages
    assert f"finish task='{echo_task.task_name}'({payloads}) result=result {SECRET}" in debug_messages


async def test_batch_task_log_hides_params_and_result_at_info(task_queue, mock_nc, echo_batch_task, caplog):
    caplog.set_level(logging.INFO)
    handler = bind_handler(task_queue, mock_nc)

    await handler([make_task_call(echo_batch_task.task_name) for _ in range(2)])

    assert task_queue.tasks_processed == 1
    messages = get_messages(caplog)
    assert not any(SECRET in message for message in messages)
    assert f"call task='{echo_batch_task.task_name}'" in messages
    assert f"finish task='{echo_batch_task.task_name}'" in messages


async def test_batch_task_log_shows_all_params_and_result_at_debug(task_queue, mock_nc, echo_batch_task, caplog):
    caplog.set_level(logging.DEBUG)
    handler = bind_handler(task_queue, mock_nc)

    msgs = [make_task_call(echo_batch_task.task_name, token=token) for token in ("first", "second")]

    await handler(msgs)

    debug_messages = get_messages(caplog, logging.DEBUG)
    payloads = [msg.data for msg in msgs]
    assert f"call task='{echo_batch_task.task_name}'({payloads})" in debug_messages
    assert f"finish task='{echo_batch_task.task_name}'({payloads}) result=['first', 'second']" in debug_messages


async def test_task_payload_not_formatted_at_info(task_queue, mock_nc, caplog):
    @task_queue.task(subject=TASK_SUBJECT)
    async def unprintable(token):
        return Unprintable()

    caplog.set_level(logging.INFO)
    handler = bind_handler(task_queue, mock_nc)

    await handler([make_task_call(unprintable.task_name)])

    assert task_queue.tasks_processed == 1
    assert task_queue.tasks_failed == 0


async def test_deeply_nested_payload_runs_at_debug(task_queue, mock_nc, caplog):
    @task_queue.task(subject=TASK_SUBJECT)
    async def ignore(value):
        pass

    caplog.set_level(logging.DEBUG)
    handler = bind_handler(task_queue, mock_nc)
    nested = "[" * 1022 + "1" + "]" * 1022
    data = f'{{"task": "{ignore.task_name}", "args": [{nested}], "kwargs": {{}}}}'.encode()

    await handler([make_task_msg(data)])

    assert task_queue.tasks_processed == 1


@pytest.mark.parametrize(("task_fixture", "msg_count"), [("failing_task", 1), ("failing_batch_task", 2)])
@pytest.mark.parametrize(
    ("num_delivered", "expected_prefix", "expected_suffix"),
    [
        (1, "retry fail task: ", " - retry=1 delay=60"),
        (MAX_RETRY + 1, "stop retry fail task: ", " - reach max retry count"),
    ],
)
async def test_failed_task_log_hides_params(
    task_queue, mock_nc, caplog, request, task_fixture, msg_count, num_delivered, expected_prefix, expected_suffix
):
    task_name = request.getfixturevalue(task_fixture).task_name
    caplog.set_level(logging.INFO)
    handler = bind_handler(task_queue, mock_nc)

    await handler([make_task_call(task_name, num_delivered) for _ in range(msg_count)])

    assert task_queue.tasks_failed == 1
    messages = get_messages(caplog)
    assert not any(SECRET in message for message in messages)
    assert f"fail task: {task_name}" in messages
    assert f"{expected_prefix}{task_name}{expected_suffix}" in messages


@pytest.mark.parametrize(("arg_type", "value", "error_type"), INVALID_ARGS)
async def test_invalid_task_args_hidden_in_traceback(task_queue, mock_nc, caplog, arg_type, value, error_type):
    @task_queue.task(subject=TASK_SUBJECT)
    async def typed(token: arg_type):
        pass

    caplog.set_level(logging.INFO)
    handler = bind_handler(task_queue, mock_nc)

    await handler([make_task_call(typed.task_name, token=value)])

    assert task_queue.tasks_failed == 1
    assert f"ValidationError: {error_type}" in caplog.text
    assert SECRET not in caplog.text


@pytest.mark.parametrize("num_delivered", [1, MAX_RETRY + 1])
async def test_failed_ack_does_not_chain_task_exception(task_queue, mock_nc, failing_task, caplog, num_delivered):
    handler = bind_handler(task_queue, mock_nc)
    msg = make_task_call(failing_task.task_name, num_delivered)
    msg.ack.side_effect = msg.nak.side_effect = ConnectionError("closed")

    with pytest.raises(ConnectionError) as exc_info:
        await handler([msg])

    assert exc_info.value.__context__ is None


@pytest.mark.parametrize("clean_bad_messages", [True, False])
async def test_bad_message_log_hides_data(task_queue, mock_nc, echo_task, caplog, clean_bad_messages):
    task_queue.clean_bad_messages = clean_bad_messages
    caplog.set_level(logging.INFO)
    handler = bind_handler(task_queue, mock_nc)
    data = f"not json {SECRET}".encode()

    await handler([make_task_msg(data)])

    messages = get_messages(caplog)
    assert not any(SECRET in message for message in messages)
    problems = [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING]
    assert len(problems) == (2 if clean_bad_messages else 1)
    assert all(TASK_SUBJECT in message and f"{len(data)} bytes" in message for message in problems)


async def test_unregistered_task_name_hidden(task_queue, mock_nc, echo_task, caplog):
    caplog.set_level(logging.INFO)
    handler = bind_handler(task_queue, mock_nc)

    await handler([make_task_call(f"unknown\n{SECRET}")])

    assert SECRET not in caplog.text
    assert any(TASK_SUBJECT in message for message in get_messages(caplog, logging.ERROR))


async def test_bad_message_log_shows_data_at_debug(task_queue, mock_nc, echo_task, caplog):
    caplog.set_level(logging.DEBUG)
    handler = bind_handler(task_queue, mock_nc)

    await handler([make_task_msg(SECRET.encode())])

    debug_messages = get_messages(caplog, logging.DEBUG)
    assert any(TASK_SUBJECT in message and SECRET in message for message in debug_messages)


@pytest.fixture(params=["delay", "send_task_by_subject"])
def publisher(request, task_queue, mock_nc, echo_task):
    if request.param == "delay":
        task_queue.bind(mock_nc)
        return (
            lambda: echo_task.delay(SECRET, token=SECRET),
            f"pub task message '{echo_task.task_name}' to subject '{TASK_SUBJECT}' to stream 'test_stream'",
        )
    return (
        lambda: send_task_by_subject(mock_nc, TASK_SUBJECT, SECRET, token=SECRET),
        f"pub task message 'None' to subject '{TASK_SUBJECT}'",
    )


async def test_publish_log_hides_args_at_info(publisher, mock_nc, caplog):
    publish_secret, expected_message = publisher
    caplog.set_level(logging.INFO)
    caplog.clear()

    await publish_secret()

    mock_nc.publish.assert_awaited_once()
    assert get_messages(caplog) == [expected_message]


async def test_publish_log_shows_args_at_debug(publisher, caplog):
    publish_secret, _ = publisher
    caplog.set_level(logging.DEBUG)

    await publish_secret()

    debug_messages = get_messages(caplog, logging.DEBUG)
    expected_args = f"args=['{SECRET}'] kwargs={{'token': '{SECRET}'}}"
    assert any(TASK_SUBJECT in message and expected_args in message for message in debug_messages)
