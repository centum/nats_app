import logging
import traceback
from operator import is_

from fastapi.encoders import jsonable_encoder
from nats.aio.msg import Msg
from pydantic import ValidationError

try:
    from sentry_sdk import capture_exception
except ImportError:
    capture_exception = None


logger = logging.getLogger(__name__)


class RedactedError(Exception):
    """Stands in for an exception in logs, where the original would expose validated values."""


def loggable_exception(e: BaseException) -> BaseException:
    """Return the exception to log, with ValidationError texts reduced to error types.

    Covers causes, contexts and exception group members. Tracebacks are kept.
    The exception itself is returned if it involves no ValidationError.
    """
    return _redact(e, frozenset())


def _redact(e: BaseException | None, parents: frozenset[int]) -> BaseException | None:
    if e is None or id(e) in parents:
        return None
    parents |= {id(e)}
    cause = _redact(e.__cause__, parents)
    # "raise ... from" sets both to the same exception: redacting it twice doubles the work at every level
    context = cause if e.__context__ is e.__cause__ else _redact(e.__context__, parents)
    is_group = isinstance(e, BaseExceptionGroup)  # noqa: F821 - ruff has no target-version and assumes Python 3.10
    members = [_redact(m, parents) for m in e.exceptions] if is_group else []

    if isinstance(e, ValidationError):
        # hide_input_in_errors still leaves union tags and dict keys in the text
        error_types = sorted({error["type"] for error in e.errors()})
        redacted = RedactedError(f"ValidationError: {', '.join(error_types)}")
    elif cause is e.__cause__ and context is e.__context__ and (not is_group or all(map(is_, members, e.exceptions))):
        return e
    elif is_group:
        redacted = e.derive(members)
    else:
        redacted = RedactedError("".join(traceback.format_exception_only(e)).strip())

    redacted.__cause__, redacted.__context__ = cause, context
    redacted.__suppress_context__ = e.__suppress_context__
    return redacted.with_traceback(e.__traceback__)


def default_error_handler(msg: Msg, e: Exception):
    logger.error(
        f"got exception during handle request on subject: '{msg.subject}'",
        exc_info=loggable_exception(e),
    )
    if isinstance(e, ValidationError):
        return {"errors": jsonable_encoder(e.errors(), exclude={"input", "url"})}

    if capture_exception:
        capture_exception(e)

    tb = e.__traceback__
    while tb.tb_next:
        tb = tb.tb_next
    kwargs = {
        "detail": str(e),
        "func": tb.tb_frame.f_code.co_name,
        "file": tb.tb_frame.f_code.co_filename.split("/")[-1],
        # "line": str(tb.tb_lineno),
    }

    return kwargs
