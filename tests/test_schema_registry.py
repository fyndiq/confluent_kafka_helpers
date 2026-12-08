import socket
import threading
import time
from unittest.mock import MagicMock, patch

import pytest
import requests
import urllib3
from confluent_kafka.avro.cached_schema_registry_client import CachedSchemaRegistryClient
from confluent_kafka.avro.error import ClientError

from confluent_kafka_helpers import schema_registry

from tests import config


class CachedSchemaRegistryClientMock(MagicMock):
    get_latest_schema = MagicMock()
    get_latest_schema.return_value = ["a", "b", "c"]
    register = MagicMock()


mock_client = CachedSchemaRegistryClientMock()
mock_serializer = MagicMock()


@pytest.fixture(scope="module")
def avro_schema_registry():
    url = config.Config.KAFKA_CONSUMER_CONFIG["schema.registry.url"]
    return schema_registry.AvroSchemaRegistry(url, mock_client, mock_serializer)


def test_init(avro_schema_registry):
    mock_client.assert_called_once_with(
        url=config.Config.KAFKA_CONSUMER_CONFIG["schema.registry.url"]
    )


def test_get_latest_schema(avro_schema_registry):
    subject = "a"
    avro_schema_registry.get_latest_schema(subject)
    mock_client.get_latest_schema.assert_called_once_with(subject)


@patch("confluent_kafka_helpers.schema_registry.avro.load", MagicMock())
def test_register_schema(avro_schema_registry):
    avro_schema_registry.register_schema("a", "b")
    assert mock_client.register.call_count == 1


STALE_CONNECTION_ERROR = urllib3.exceptions.ProtocolError(
    "Connection aborted.", ConnectionResetError("Remote end closed connection without response")
)


@pytest.fixture
def retrying_client():
    with patch("confluent_kafka_helpers.schema_registry.time.sleep") as sleep:
        client = schema_registry.RetryingSchemaRegistryClient({"url": "https://registry:443"})
        client._sleep = sleep
        yield client


@pytest.mark.parametrize("method", ["register", "check_registration"])
def test_retrying_client_succeeds_on_second_attempt(retrying_client, method):
    with patch.object(
        CachedSchemaRegistryClient, method, side_effect=[STALE_CONNECTION_ERROR, 42]
    ) as parent:
        assert getattr(retrying_client, method)("topic-key", "schema") == 42
    assert parent.call_count == 2
    retrying_client._sleep.assert_called_once()


@pytest.mark.parametrize(
    "error",
    [
        STALE_CONNECTION_ERROR,
        urllib3.exceptions.NewConnectionError(None, "refused"),
        urllib3.exceptions.MaxRetryError(None, "/subjects", "too many"),
        urllib3.exceptions.ReadTimeoutError(None, "/subjects", "Read timed out."),
        requests.exceptions.ReadTimeout("Read timed out."),
        ConnectionResetError("reset"),
        TimeoutError("timed out"),
    ],
)
def test_retrying_client_gives_up_after_max_attempts(retrying_client, error):
    with patch.object(CachedSchemaRegistryClient, "register", side_effect=error) as parent:
        with pytest.raises(type(error)):
            retrying_client.register("topic-key", "schema")
    assert parent.call_count == 3
    assert retrying_client._sleep.call_count == 2


def test_retrying_client_does_not_retry_non_transient_errors(retrying_client):
    error = ClientError("Incompatible Avro schema:409")
    with patch.object(CachedSchemaRegistryClient, "register", side_effect=error) as parent:
        with pytest.raises(ClientError):
            retrying_client.register("topic-key", "schema")
    assert parent.call_count == 1
    retrying_client._sleep.assert_not_called()


def test_retrying_client_retries_real_register_call(retrying_client):
    retrying_client._send_request = MagicMock(
        side_effect=[STALE_CONNECTION_ERROR, ({"id": 7}, 200)]
    )
    assert retrying_client.register("topic-key", "schema") == 7
    assert retrying_client._send_request.call_count == 2
    # cached afterwards, no further requests
    assert retrying_client.register("topic-key", "schema") == 7
    assert retrying_client._send_request.call_count == 2


def test_avro_schema_registry_uses_the_timeout_client_by_default():
    registry = schema_registry.AvroSchemaRegistry("https://registry:443")
    assert isinstance(registry.client, schema_registry.RetryingSchemaRegistryClient)


def test_retrying_client_sets_timeouts_on_both_request_paths():
    client = schema_registry.RetryingSchemaRegistryClient({"url": "https://registry:443"})
    timeout = client._https_session.connection_pool_kw["timeout"]
    assert (timeout.connect_timeout, timeout.read_timeout) == (5.0, 10.0)
    for prefix in ("http://registry", "https://registry"):
        assert client._session.get_adapter(prefix).timeout == (5.0, 10.0)


@pytest.fixture
def silent_server():
    """A TCP server that accepts connections and never sends a response."""
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen()
    accepted = []
    stop = threading.Event()

    def accept():
        server.settimeout(0.05)
        while not stop.is_set():
            try:
                accepted.append(server.accept()[0])
            except OSError:
                continue

    thread = threading.Thread(target=accept, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.getsockname()[1]}"
    stop.set()
    thread.join()
    for conn in accepted:
        conn.close()
    server.close()


class FastTimeoutClient(schema_registry.RetryingSchemaRegistryClient):
    connect_timeout_seconds = 0.2
    read_timeout_seconds = 0.2


def test_http_request_to_a_silent_registry_times_out(silent_server):
    client = FastTimeoutClient({"url": silent_server})
    started = time.monotonic()
    with pytest.raises(requests.exceptions.ReadTimeout):
        client._send_request(f"{silent_server}/subjects")
    assert time.monotonic() - started < 2


def test_https_session_request_to_a_silent_registry_times_out(silent_server):
    # The urllib3 pool manager is what CachedSchemaRegistryClient uses for https URLs.
    # Its timeout does not depend on TLS, so a plain http server exercises it.
    client = FastTimeoutClient({"url": "https://registry:443"})
    started = time.monotonic()
    with pytest.raises(urllib3.exceptions.MaxRetryError) as exc_info:
        client._https_session.request("GET", f"{silent_server}/subjects", retries=0)
    assert isinstance(exc_info.value.reason, urllib3.exceptions.ReadTimeoutError)
    assert time.monotonic() - started < 2


@patch("confluent_kafka_helpers.schema_registry.time.sleep", MagicMock())
def test_register_against_a_silent_registry_gives_up_instead_of_hanging(silent_server):
    client = FastTimeoutClient({"url": silent_server})
    started = time.monotonic()
    with pytest.raises(requests.exceptions.ReadTimeout):
        client.register("topic-key", MagicMock(name="schema"))
    # 3 attempts x 0.2 s read timeout
    assert time.monotonic() - started < 3
