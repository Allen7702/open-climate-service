import atexit
import ipaddress
import os
import shutil
import socket
import tempfile
import time
import uuid
from collections.abc import Callable, Generator
from pathlib import Path
from typing import Any

_TEST_CONFIG = """\
extent:
  name: Sierra Leone
  bbox: [-13.5, 6.9, -10.1, 10.0]
  country_code: SLE
data_dir: ./data
"""

# The suite's own instance, set before anything from open_geo_service is imported. Store
# paths such as ARTIFACTS_DIR are resolved from the config when their module is imported, so
# a config set later, by a fixture, comes too late: they would already name the developer's
# `data_dir` from `.env`, or the XDG fallback without one. `load_dotenv` does not overwrite a
# variable that is already set, so `.env` cannot take this back.
_TEST_INSTANCE = Path(tempfile.mkdtemp(prefix="ogs-test-instance-"))
atexit.register(shutil.rmtree, _TEST_INSTANCE, ignore_errors=True)
TEST_CONFIG_FILE = _TEST_INSTANCE / "geoservice.yaml"
TEST_DATA_ROOT = _TEST_INSTANCE / "data"
# The caller's own value, restored when a session ends, so a process that runs pytest and then
# carries on (an IDE calling pytest.main(), a notebook) is not left pointing at the test instance.
_CALLERS_CONFIG = os.environ.get("GEOSERVICE_CONFIG")


def _use_test_instance() -> None:
    TEST_CONFIG_FILE.parent.mkdir(parents=True, exist_ok=True)
    TEST_CONFIG_FILE.write_text(_TEST_CONFIG, encoding="utf-8")
    os.environ["GEOSERVICE_CONFIG"] = str(TEST_CONFIG_FILE)


_use_test_instance()

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from starlette.types import ASGIApp, Receive, Scope, Send  # noqa: E402

from open_geo_service import config as api_config  # noqa: E402
from open_geo_service import plugin_discovery, writer_lease  # noqa: E402
from open_geo_service.features import tiles  # noqa: E402
from open_geo_service.ingestions import services as ingestion_services  # noqa: E402
from open_geo_service.main import app  # noqa: E402
from open_geo_service.openeo import earthkit_processes, xclim_processes  # noqa: E402
from open_geo_service.shared import compute, urls  # noqa: E402
from open_geo_service.stac import catalog_files  # noqa: E402
from open_geo_service.storage import s3_lease  # noqa: E402

_connect = socket.socket.connect
_connect_ex = socket.socket.connect_ex
_getaddrinfo = socket.getaddrinfo


def _local_only(address: Any) -> None:
    """Refuse a connection that would leave the machine.

    A test that reaches a data source fails when the network does, and every developer and
    CI run sends it again, so parallel workers multiply the load on servers that may block
    us. Stub the source instead, as the sync tests do with `_query_available_periods`; only a
    test marked `integration` gets through (see `_integration`).
    """
    host = address[0] if isinstance(address, tuple) else None  # a Unix socket's address is a path
    if host is None or host == "localhost":
        return
    try:
        if ipaddress.ip_address(host).is_loopback:
            return
    except ValueError:
        pass  # a host name other than localhost
    raise OSError(f"tests must not connect outside localhost; stub the call that reached {address}")


def _guarded_getaddrinfo(host: Any, *args: Any, **kwargs: Any) -> Any:
    # Before the resolver, so an unstubbed host name fails at once instead of after a DNS timeout.
    name = host.decode() if isinstance(host, bytes) else host
    if isinstance(name, str) and name != "localhost":
        try:
            ipaddress.ip_address(name)
        except ValueError:
            raise OSError(f"tests must not resolve host names; stub the call that looked up {name!r}") from None
    return _getaddrinfo(host, *args, **kwargs)


def _guarded_connect(self: socket.socket, address: Any) -> None:
    _local_only(address)
    _connect(self, address)


def _guarded_connect_ex(self: socket.socket, address: Any) -> int:
    _local_only(address)
    return _connect_ex(self, address)


_HOSTED_S3_KEYS = ("bucket", "endpoint", "region", "access_key_id", "secret_access_key")


def pytest_addoption(parser: pytest.Parser) -> None:
    # An option rather than the variables alone: `.env` is loaded into every run, and its
    # environment reaches the xdist workers, so the variables cannot tell a run to use them.
    parser.addoption(
        "--s3-hosted",
        action="store_true",
        help="run the S3 tests against the bucket named by GEOSERVICE_TEST_S3_* (in .env), not RustFS",
    )


def pytest_configure(config: pytest.Config) -> None:
    if config.getoption("--s3-hosted") and not os.environ.get("GEOSERVICE_TEST_S3_BUCKET"):
        raise pytest.UsageError("--s3-hosted needs GEOSERVICE_TEST_S3_BUCKET, set in .env or the environment")


def pytest_sessionstart(session: pytest.Session) -> None:
    # A repeated pytest.main() in one process can reuse this module without running its top
    # level again, so the test instance is set again here, after the previous session's restore.
    _use_test_instance()
    # For the whole session rather than per test, so threads a test leaves running are covered too.
    socket.socket.connect = _guarded_connect  # type: ignore[method-assign]
    socket.socket.connect_ex = _guarded_connect_ex  # type: ignore[method-assign]
    socket.getaddrinfo = _guarded_getaddrinfo


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    # Mark every case that writes to the S3 test bucket, so `-m s3` runs exactly those.
    for item in items:
        callspec = getattr(item, "callspec", None)
        on_s3 = callspec is not None and callspec.params.get("storage_backend") == "s3"
        if on_s3 or "s3_backend" in getattr(item, "fixturenames", ()):
            item.add_marker(pytest.mark.s3)


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    socket.socket.connect = _connect  # type: ignore[method-assign]
    socket.socket.connect_ex = _connect_ex  # type: ignore[method-assign]
    socket.getaddrinfo = _getaddrinfo
    if _CALLERS_CONFIG is None:
        os.environ.pop("GEOSERVICE_CONFIG", None)
    else:
        os.environ["GEOSERVICE_CONFIG"] = _CALLERS_CONFIG


@pytest.fixture(autouse=True)
def _integration(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """Let a test marked `integration`, or an S3 test run against the hosted bucket, reach the network.

    Integration tests are left out of a plain run and run with `make test-integration`, which
    assumes the key of every data source is set up, so that no source goes untested unnoticed.
    With `--s3-hosted`, the bucket policy calls (boto3) and the tests' anonymous reads go through
    Python's sockets, unlike obstore.
    """
    hosted_s3 = request.config.getoption("--s3-hosted") and request.node.get_closest_marker("s3") is not None
    if request.node.get_closest_marker("integration") is None and not hosted_s3:
        return
    monkeypatch.setattr(socket.socket, "connect", _connect)
    monkeypatch.setattr(socket.socket, "connect_ex", _connect_ex)
    monkeypatch.setattr(socket, "getaddrinfo", _getaddrinfo)


@pytest.fixture(autouse=True)
def _reset_config_cache() -> Generator[None, None, None]:
    api_config._cache = None
    xclim_processes._cache = None
    earthkit_processes._cache = None
    # Warnings about an unusable base URL are emitted once per distinct value for the life of
    # the process, so without this a test asserting on one depends on whether an earlier test
    # happened to use the same value.
    urls._forget_base_url_warnings()
    # A job a test leaves running would otherwise hold its slot for every later test.
    compute.reset_job_slots()
    # A test that installs a plugin rescans; the plugins found before it are put back after.
    installed_plugins = plugin_discovery._installed_plugins()
    # Keyed on records.json, so a test that patches the lookup itself would otherwise be
    # served whatever an earlier test cached for the same file.
    ingestion_services._store_artifacts_cache = None
    ingestion_services._open_repositories.clear()
    ingestion_services._open_sessions.clear()
    yield
    # A store write takes the instance's writer lease for the rest of the process; each test
    # starts as a process that has written nothing.
    writer_lease.release_all()
    api_config._cache = None
    xclim_processes._cache = None
    earthkit_processes._cache = None
    urls._forget_base_url_warnings()
    plugin_discovery._installed = installed_plugins


@pytest.fixture(autouse=True)
def _no_vector_tiles(monkeypatch: pytest.MonkeyPatch) -> None:
    """Refresh feature collections without building their PMTiles archive.

    A build takes about a second, and most tests refresh a collection for its GeoParquet only.
    The archive is display output whose failure never fails a refresh, so skipping it changes
    nothing else; `test_feature_tiles.py` overrides this fixture to build it.
    """
    monkeypatch.setattr(tiles, "build_archive", lambda *_args, **_kwargs: None)


@pytest.fixture(autouse=True)
def _unset_configured_base_url(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serve tests from the request's own origin, whatever the developer's environment says.

    `GEOSERVICE_BASE_URL` is documented in `.env.example` and loaded by compose via
    `env_file`, so it is routinely exported on a machine that runs an instance. Every route
    that builds an absolute URL reads it, so with it set the assertions that pin
    `http://testserver/...` fail — a test run whose result depends on the shell it was started
    from. Tests that need a configured origin set it themselves.

    `ROOT_PATH` is the same hazard one step earlier: `create_app()` reads it when `main` is
    imported, so the shared `app` above already carries the developer's prefix by the time this
    fixture runs, and unsetting the variable alone leaves every route rendering it. The
    attribute is reset too, since FastAPI copies `app.root_path` into each request scope.
    """
    monkeypatch.delenv("GEOSERVICE_BASE_URL", raising=False)
    monkeypatch.delenv("ROOT_PATH", raising=False)
    monkeypatch.setattr(app, "root_path", "")


@pytest.fixture(autouse=True)
def _no_catalog_files_on_record_writes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Write records without rewriting `catalog/` after each write.

    Most tests write records with fake store paths, which no collection can be built from, and a
    rewrite after every write would describe each of them. `client` writes the catalog before a
    `/stac` request instead; `test_catalog_files.py` overrides this fixture to test the rewrite.
    """
    monkeypatch.setattr(ingestion_services, "rewrite_catalog", lambda: None)


@pytest.fixture(autouse=True)
def _catalog_caught_up() -> Generator[None]:
    """Forget a failed catalog rewrite, which would keep later tests' replaced files."""
    yield
    catalog_files._behind.clear()


LEASE_TIMINGS = {"RENEW_SECONDS": 1.0, "STOP_SECONDS": 6.0}

RUSTFS_IMAGE = "rustfs/rustfs:1.0.7"
"""The S3-compatible server the S3 backend is tested against, chosen by its conditional writes (CLIM-1331)."""

_RUSTFS_KEY, _RUSTFS_SECRET, _RUSTFS_BUCKET = "geoservice", "geoservice-secret", "geoservice-test"


@pytest.fixture(scope="session")
def s3_bucket(request: pytest.FixtureRequest) -> Generator[dict[str, Any]]:
    """The bucket the S3 tests write to, as `storage` block keys.

    With `--s3-hosted` (`make test-s3-hosted`), the hosted bucket named by the
    `GEOSERVICE_TEST_S3_*` variables; otherwise an empty one on RustFS in Docker, skipped
    without Docker. Test prefixes are not removed; a hosted test bucket needs a rule that
    expires its objects.
    """
    if request.config.getoption("--s3-hosted"):
        hosted = {key: os.environ.get(f"GEOSERVICE_TEST_S3_{key.upper()}") for key in _HOSTED_S3_KEYS}
        yield {key: value for key, value in hosted.items() if value}
        return
    yield from _rustfs()


def _rustfs() -> Generator[dict[str, Any]]:
    import docker
    import pyarrow.fs
    from testcontainers.core.container import DockerContainer

    try:
        docker.from_env().ping()
    except Exception:
        pytest.skip("the S3 backend is tested against RustFS in Docker, which is not running")
    container = (
        DockerContainer(RUSTFS_IMAGE)
        .with_env("RUSTFS_ACCESS_KEY", _RUSTFS_KEY)
        .with_env("RUSTFS_SECRET_KEY", _RUSTFS_SECRET)
        .with_exposed_ports(9000)
    )
    container.start()
    try:
        host = "127.0.0.1" if container.get_container_host_ip() in ("localhost", "127.0.0.1") else None
        if host is None:
            pytest.skip("the S3 tests need the Docker host on this machine; tests reach only localhost")
        endpoint = f"http://{host}:{container.get_exposed_port(9000)}"
        s3 = pyarrow.fs.S3FileSystem(
            access_key=_RUSTFS_KEY,
            secret_key=_RUSTFS_SECRET,
            endpoint_override=endpoint.removeprefix("http://"),
            scheme="http",
            region="us-east-1",
            allow_bucket_creation=True,
            connect_timeout=1,
        )
        deadline = time.monotonic() + 30
        while True:
            try:
                s3.create_dir(_RUSTFS_BUCKET)
                break
            except OSError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.2)
        yield {
            "bucket": _RUSTFS_BUCKET,
            "endpoint": endpoint,
            "region": "us-east-1",
            "access_key_id": _RUSTFS_KEY,
            "secret_access_key": _RUSTFS_SECRET,
        }
    finally:
        container.stop()


@pytest.fixture
def s3_backend(s3_bucket: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Put `catalog/` in the `s3_bucket` test bucket, under a prefix of the test's own; returns the `storage` block."""
    block = {
        "backend": "s3",
        **s3_bucket,
        "prefix": f"test-{uuid.uuid4().hex}",
        "connect_timeout_seconds": 2,
        "timeout_seconds": 10,
        "retries": 1,
    }
    monkeypatch.setattr(api_config, "get_storage", lambda: block)
    # The writer lease in the bucket, on a test's time scale: a lease left by a killed writer is taken over in seconds.
    for name, seconds in LEASE_TIMINGS.items():
        monkeypatch.setattr(s3_lease, name, seconds)
    return block


@pytest.fixture(params=["local", "s3"])
def storage_backend(request: pytest.FixtureRequest) -> str:
    """Run a test on the local disk and again with `catalog/` in an S3 bucket (`s3_backend`)."""
    if request.param == "s3":
        if request.node.get_closest_marker("local_storage_only"):
            pytest.skip("runs on the local disk only")
        request.getfixturevalue("s3_backend")
    return str(request.param)


@pytest.fixture
def restart_writer() -> Generator[Callable[[], None]]:
    """Start the app and stop it, as a writer that restarts does, for what it does at startup.

    Stopping it shuts the job services down; they are made live again for the tests after this one.
    """
    from open_geo_service.jobs.service import reset_job_service
    from open_geo_service.openeo.jobs import reset_openeo_job_service

    def restart() -> None:
        with TestClient(app):
            pass

    yield restart
    reset_job_service()
    reset_openeo_job_service()


class CatalogWritingClient(TestClient):
    """A client that writes `catalog/` from the records before each `/stac` request.

    `/stac` serves the written files, and many tests set up what is published by patching the
    record lookup rather than by writing records, which would rewrite the catalog in production.
    """

    def request(self, method: str, url: Any, *args: Any, **kwargs: Any) -> Any:
        if str(url).split("?")[0].removeprefix(str(self.base_url)).startswith("/stac"):
            catalog_files.write_catalog()
        return super().request(method, url, *args, **kwargs)


@pytest.fixture
def client() -> TestClient:
    return CatalogWritingClient(app)


MountedClientFactory = Callable[..., TestClient]


@pytest.fixture
def mounted_client_factory() -> MountedClientFactory:
    """Build a client that reaches the app the way uvicorn does under `--root-path`.

    Uvicorn sets `scope["root_path"]` *and* prepends it to `scope["path"]`, so `/manage` under
    `/geoservice` arrives as `/geoservice/manage`. `TestClient(root_path=...)` only sets the former, which
    makes any prefix-stripping code a no-op under test and lets a test pass with the strip
    removed. The prefix is passed verbatim, so a trailing slash reaches the app as it would in
    production.
    """

    def make(root_path: str = "/geoservice", target: ASGIApp = app) -> TestClient:
        async def uvicorn_shaped(scope: Scope, receive: Receive, send: Send) -> None:
            if scope["type"] == "http":
                scope = {**scope, "root_path": root_path, "path": root_path + scope["path"]}
            await target(scope, receive, send)

        return TestClient(uvicorn_shaped)

    return make


class WebhookReceiver:
    """The configured notification webhook: what it was sent, and how it answers."""

    def __init__(self) -> None:
        self.enabled = True
        self.status = 200
        self.refused: set[str] = set()
        """Automation ids whose posts are answered 503 whatever ``status`` is."""
        self.posts: list[tuple[int, str, dict[str, Any]]] = []
        """Every post as (the status it was answered with, its Idempotency-Key, its body)."""


@pytest.fixture
def webhook(monkeypatch: pytest.MonkeyPatch) -> WebhookReceiver:
    """Notifications configured, posted in the calling thread to a receiver that records them."""
    import httpx

    from open_geo_service.notifications import webhook as notifications

    receiver = WebhookReceiver()

    def post(url: str, *, json: dict[str, Any], headers: dict[str, str], timeout: float) -> httpx.Response:
        status = 503 if json.get("id") in receiver.refused else receiver.status
        receiver.posts.append((status, headers["Idempotency-Key"], json))
        return httpx.Response(status)

    monkeypatch.setattr(
        notifications, "webhook_url", lambda: "http://hooks.test/geoservice" if receiver.enabled else None
    )
    monkeypatch.setattr(notifications.httpx, "post", post)
    monkeypatch.setattr(notifications, "_kick", notifications.send_due)
    return receiver


def named_exports(monkeypatch: pytest.MonkeyPatch, *definitions: dict[str, Any]) -> list[dict[str, Any]]:
    """Stand in for validated pipelines owning these named exports; return the list to edit in place.

    A pipeline owns the named export under its id. Tests about rendering or delivering an export
    need the definition resolvable by name, not a stored, validated pipeline behind it.
    """
    from open_geo_service.pipelines import exports as pipeline_exports

    owned = list(definitions)
    monkeypatch.setattr(pipeline_exports, "pipeline_export_definitions", lambda: owned)
    return owned
