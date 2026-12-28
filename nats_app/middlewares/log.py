import logging
from datetime import datetime
from functools import wraps

from nats.aio.msg import Msg

from nats_app.errors import loggable_exception

logger = logging.getLogger(__name__)


def log_request(next_handler):
    @wraps(next_handler)
    async def handler(msg: Msg):
        start = datetime.now()
        result = None
        try:
            result = await next_handler(msg)
        except Exception as e:
            logger.error(f"NATS RPC failed: {msg.subject}", exc_info=loggable_exception(e))
            raise
        finally:
            logger.info(f"NATS RPC: {msg.subject} took {datetime.now() - start}")
            logger.debug("NATS RPC: %s(%s) -> %s", msg.subject, msg.data, result)
        return result

    return handler
