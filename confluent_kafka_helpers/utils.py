import math
import re
import time
from functools import wraps
from typing import Any, Callable
from urllib.parse import urlsplit, urlunsplit

import structlog
from confluent_kafka import KafkaError

logger = structlog.get_logger(__name__)

REDACTED = "***"
SENSITIVE_KEY_PATTERN = re.compile(r"password|secret|token|key", re.IGNORECASE)


def validate_timeout(timeout: float, *, name: str = "timeout", allow_zero: bool = True) -> None:
    if (
        isinstance(timeout, bool)
        or not isinstance(timeout, (int, float))
        or not math.isfinite(timeout)
        or timeout < 0
        or (not allow_zero and timeout == 0)
    ):
        bound = "nonnegative" if allow_zero else "positive"
        raise ValueError(f"{name} must be finite and {bound}")


def is_retryable_commit_error(error: KafkaError) -> bool:
    return not error.fatal() and error.code() in {
        KafkaError.REQUEST_TIMED_OUT,
        KafkaError.BROKER_NOT_AVAILABLE,
        KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
        KafkaError.NOT_COORDINATOR,
    }


def is_lost_assignment(error: KafkaError) -> bool:
    return not error.fatal() and error.code() in {
        KafkaError.UNKNOWN_MEMBER_ID,
        KafkaError._ASSIGNMENT_LOST,
    }


def is_commit_rebalance_error(error: KafkaError) -> bool:
    return is_lost_assignment(error) or (
        not error.fatal()
        and error.code() in {KafkaError.ILLEGAL_GENERATION, KafkaError.REBALANCE_IN_PROGRESS}
    )


def retry_exception(exceptions, retries=3, condition: Callable = lambda exc: True, delay=0):
    def decorator(func):
        @wraps(func)
        def wrapped(*args, **kwargs):
            retry_count = 0
            while True:
                try:
                    return func(*args, **kwargs)
                except Exception as exc:
                    if any([isinstance(exc, e) for e in exceptions]) and condition(exc):
                        logger.warning("Retrying exception", exc=exc, retry=retry_count)
                        retry_count += 1
                        if retry_count < retries:
                            if delay:
                                time.sleep(delay * 2 ** (retry_count - 1))
                            continue
                    raise

        return wrapped

    return decorator


def _is_sensitive(key: Any, value: Any) -> bool:
    has_value = value is not None and value != ""
    return isinstance(key, str) and bool(SENSITIVE_KEY_PATTERN.search(key)) and has_value


def _mask_url_password(value: str) -> str:
    try:
        parts = urlsplit(value)
    except ValueError:
        return value
    if not parts.scheme or "@" not in value:
        return value

    if "@" in parts.netloc:
        userinfo, _, host = parts.netloc.rpartition("@")
    else:
        # An unencoded '/', '?' or '#' in the password ends urlsplit's netloc early,
        # so everything between the scheme and the last '@' is the userinfo instead.
        prefix = f"{parts.scheme}://"
        scheme_part, _, authority_and_rest = value.partition("://")
        if f"{scheme_part.lower()}://" != prefix:
            return value
        userinfo, _, host_and_rest = authority_and_rest.rpartition("@")
        try:
            parts = urlsplit(f"{prefix}{host_and_rest}")
        except ValueError:
            return value
        host = parts.netloc

    username, _, password = userinfo.partition(":")
    if not password:
        return value
    return urlunsplit(parts._replace(netloc=f"{username}:{REDACTED}@{host}"))


def redact_config(config: Any) -> Any:
    """
    Return a copy of a (possibly nested) config that is safe to log.

    Values whose key contains `password`, `secret`, `token` or `key` are
    replaced with `***`, and passwords in URLs (`scheme://user:pass@host`)
    are masked as `scheme://user:***@host`. The original config is not
    modified.

    Example:
        >>> redact_config({
        ...     'sasl.password': 'hunter2',
        ...     'schema.registry.url': 'https://user:hunter2@registry:443',
        ... })
        {'sasl.password': '***', 'schema.registry.url': 'https://user:***@registry:443'}
    """
    if isinstance(config, dict):
        return {
            key: REDACTED if _is_sensitive(key, value) else redact_config(value)
            for key, value in config.items()
        }
    if isinstance(config, list):
        return [redact_config(item) for item in config]
    if isinstance(config, tuple):
        return tuple(redact_config(item) for item in config)
    if isinstance(config, str):
        return _mask_url_password(config)
    return config
