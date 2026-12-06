"""The ASGI middleware that decides every request before the application reads its body."""

from __future__ import annotations

import logging
import os
import time
import urllib.parse
from contextvars import ContextVar
from http.cookies import SimpleCookie

import anyio.to_thread
from fastapi import Request
from starlette.applications import Starlette
from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import JSONResponse, RedirectResponse
from starlette.routing import Match
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from open_geo_service import config as api_config
from open_geo_service import read_only
from open_geo_service.auth import oidc, sessions
from open_geo_service.auth.route_table import gated, listed_tier
from open_geo_service.auth.tokens import (
    ANONYMOUS,
    OPEN,
    AccessSettings,
    OidcProvider,
    Principal,
    Tier,
    access_settings,
    authenticate,
    authentication_on,
)
from open_geo_service.shared.negotiation import prefers_html, wants_json
from open_geo_service.shared.urls import BASE_URL_ENV, mount_prefix, strip_mount

logger = logging.getLogger(__name__)

_FAILURE_LOG_INTERVAL = 60.0
_failures_since_log = 0
_last_failure_log = float("-inf")


_SAFE_METHODS = frozenset({"GET", "HEAD"})
# Posted by a browser before it holds a session, so checked for origin like a cookie's writes.
_SIGN_IN_FORMS = frozenset({"/sign-in", "/sign-out"})

_viewer: ContextVar[Principal | None] = ContextVar("viewer", default=None)


def principal_of(request: Request) -> Principal:
    """The principal the access middleware resolved for this request."""
    principal = getattr(request.state, "principal", ANONYMOUS)
    assert isinstance(principal, Principal)
    return principal


def current_viewer() -> Principal:
    """The principal of the request being handled, for page parts every page renders.

    Outside a request, as when a test renders a page directly, it is `ANONYMOUS` with
    authentication on, so such a page shows no operator forms, and `OPEN` with it off.
    """
    viewer = _viewer.get()
    if viewer is not None:
        return viewer
    return ANONYMOUS if authentication_on() else OPEN


def request_principal() -> Principal | None:
    """The principal of the request being handled, or None outside a request."""
    return _viewer.get()


def session_cookie_path(request: Request) -> str:
    """The cookie path: the mount prefix, so another app on the same host never receives it."""
    return mount_prefix(request) or "/"


class AccessMiddleware:
    """Resolve the caller, apply read-only mode, and compare the caller's tier with the route's.

    Registered inside CORS, so a refusal still carries the headers a browser needs to read it.
    `OPTIONS` preflights pass, so a browser learns about the refusal from the real request.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["method"] == "OPTIONS":
            await self.app(scope, receive, send)
            return
        method: str = scope["method"]
        # Matched as the routes see the path, so a deployment prefix cannot hide a gated route.
        path = strip_mount(scope["path"], str(scope.get("root_path", "")))
        required = listed_tier(method, path)
        if required is None and not _served(scope):
            # Answered 404 by the application, rather than refused as if it were a gated route.
            await self.app(scope, receive, send)
            return
        if api_config.is_read_only() and read_only.is_blocked(method, path):
            message = read_only.MESSAGE.format(method=method, path=path)
            await _refuse(403, "read-only", "PermissionsInsufficient", message)(scope, receive, send)
            return
        principal = OPEN
        settings = access_settings()
        require_for_read = settings.require_for_read
        if settings.on:
            headers = Headers(scope=scope)
            authorization = headers.get("authorization")
            session_id = _session_id(headers)
            if authorization is None and session_id is not None:
                session = sessions.resolve(session_id, settings)
                if session is None:
                    # An expired or unknown cookie is no credential, not a refusal: refusing it
                    # would lock the browser out of every page, the sign-in page included.
                    send = _clearing_cookie(send, session_cookie_path(Request(scope)))
                principal = session or ANONYMOUS
                by_cookie = session is not None
            else:
                try:
                    resolved = await _authenticate(authorization, settings)
                except oidc.ProviderUnavailable as exc:
                    # Not a 401: a client would discard a token that may well be valid.
                    logger.warning("Could not check a token: %s", exc)
                    message = "The sign-in provider that issued the token cannot be reached. Try again later."
                    await _refuse(503, "authentication", "ServiceUnavailable", message)(scope, receive, send)
                    return
                if resolved is None:
                    log_rejected_credential()
                    message = "The credential is not valid for this instance."
                    await _refuse(401, "authentication", "TokenInvalid", message)(scope, receive, send)
                    return
                principal = resolved
                by_cookie = False
            browser_form = by_cookie or (path in _SIGN_IN_FORMS and authorization is None)
            if method not in _SAFE_METHODS and browser_form and not _same_origin(scope, headers):
                message = f"{method} {path} from a page on another site is refused."
                if path in _SIGN_IN_FORMS:
                    # A cookie's own writes are rarely misdirected; a refused sign-in usually means
                    # a proxy hides the address the browser used.
                    message += " If this instance runs behind a proxy, set GEOSERVICE_BASE_URL to its public address."
                await _refuse(403, "authentication", "PermissionsInsufficient", message)(scope, receive, send)
                return
            needed = Tier.OPERATOR if required is None else required
            if needed is Tier.PUBLIC and require_for_read and gated(method, path, page=_asks_for_page(scope, path)):
                needed = Tier.AUTHENTICATED
            if principal.tier < needed:
                tier = needed.name.lower()
                if principal is ANONYMOUS and method in _SAFE_METHODS and _asks_for_page(scope, path):
                    # A signed-out browser is sent to sign in and brought back, not shown JSON.
                    await _to_sign_in(Request(scope), path)(scope, receive, send)
                elif principal is ANONYMOUS:
                    message = f"{method} {path} needs a token with the {tier} tier."
                    await _refuse(401, "authentication", "AuthenticationRequired", message)(scope, receive, send)
                else:
                    message = f"{method} {path} needs the {tier} tier, which {principal.id} does not have."
                    await _refuse(403, "authentication", "PermissionsInsufficient", message)(scope, receive, send)
                return
            if require_for_read or principal is not ANONYMOUS:
                # The answer can be for this caller alone (their stored workflows and jobs, the
                # datasets they may read), so a shared cache in front must not keep it.
                send = _private(send)
        scope.setdefault("state", {})["principal"] = principal
        reset = _viewer.set(principal)
        try:
            await self.app(scope, receive, send)
        finally:
            _viewer.reset(reset)


async def _authenticate(authorization: str | None, settings: AccessSettings) -> Principal | None:
    """The principal an ``Authorization`` header names, as `tokens.authenticate` decides it, or a person.

    Raises oidc.ProviderUnavailable when the provider cannot be reached to check a token.

    A person sends an OIDC access token as openEO's ``Bearer oidc/<provider>/<token>``, or as a
    plain ``Bearer <token>`` that a configured provider issued. Checking it may fetch the
    provider's keys, so it runs off the event loop.
    """
    provider, token = _oidc_credential(authorization, settings.providers)
    if provider is None:
        return authenticate(authorization, settings.tokens)
    try:
        person = await anyio.to_thread.run_sync(oidc.person_from_access_token, token, provider)
    except oidc.ProviderUnavailable:
        raise
    except oidc.TokenRejected as exc:
        logger.debug("Rejected an OIDC token: %s", exc)
        return None
    return oidc.principal_for_person(person, settings.providers)


def _oidc_credential(authorization: str | None, providers: tuple[OidcProvider, ...]) -> tuple[OidcProvider | None, str]:
    """The provider an OIDC bearer token is for, and the token; no provider for any other credential."""
    scheme, _, credential = (authorization or "").partition(" ")
    credential = credential.strip()
    if scheme.lower() != "bearer" or not providers:
        return None, ""
    if credential.startswith("oidc/"):
        provider_id, _, token = credential.removeprefix("oidc/").partition("/")
        # An unknown provider id falls through to the named tokens, which refuse it.
        return next((p for p in providers if p.id == provider_id), None), token
    issuer = oidc.unverified_issuer(credential)
    return next((p for p in providers if p.issuer == issuer), None), credential


def _session_id(headers: Headers) -> str | None:
    cookie = SimpleCookie()
    try:
        cookie.load(headers.get("cookie", ""))
    except Exception:  # noqa: BLE001 - a malformed Cookie header carries no session
        return None
    morsel = cookie.get(sessions.COOKIE)
    return morsel.value if morsel is not None and morsel.value else None


def _same_origin(scope: Scope, headers: Headers) -> bool:
    """Whether a browser request comes from a page of this instance.

    `Origin` must be one of `page_origins`, scheme, host and port alike. Without it,
    `Sec-Fetch-Site` must say same-origin. A request with neither is refused, since only a
    browser sends the cookie.
    """
    origin = headers.get("origin")
    if origin is None:
        return headers.get("sec-fetch-site") == "same-origin"
    return origin in page_origins(scope)


def page_origins(scope: Scope) -> set[str]:
    """The origins this instance's pages are served from.

    The one the request addressed, and `GEOSERVICE_BASE_URL`'s, which behind a TLS proxy is the
    one the browser sees.
    """
    origins = {f"{scope.get('scheme', 'http')}://{Headers(scope=scope).get('host', '')}"}
    configured = urllib.parse.urlsplit(os.getenv(BASE_URL_ENV, "").strip())
    if configured.scheme and configured.netloc:
        origins.add(f"{configured.scheme}://{configured.netloc}")
    return origins


def _clearing_cookie(send: Send, path: str) -> Send:
    """`send`, adding a header that clears the session cookie to the response."""

    async def wrapped(message: Message) -> None:
        if message["type"] == "http.response.start":
            headers = MutableHeaders(scope=message)
            # A sign-in sent with a stale cookie sets a new one, which must not be cleared too.
            if not any(value.startswith(f"{sessions.COOKIE}=") for value in headers.getlist("set-cookie")):
                headers.append("set-cookie", sessions.expired_cookie(path))
        await send(message)

    return wrapped


def _private(send: Send) -> Send:
    """`send`, marking the response `Cache-Control: private`, before any caching the route sets.

    A browser keeps what the route allows; a shared cache keeps nothing.
    """

    async def wrapped(message: Message) -> None:
        if message["type"] == "http.response.start":
            headers = MutableHeaders(scope=message)
            own = headers.get("cache-control", "")
            directives = {directive.strip().split("=")[0].lower() for directive in own.split(",")}
            if not directives & {"private", "no-store"}:
                headers["cache-control"] = f"private, {own}" if own else "private"
        await send(message)

    return wrapped


def _asks_for_page(scope: Scope, path: str) -> bool:
    """Whether a browser asks for a page rather than data, as the routes decide it.

    `/` answers HTML unless JSON is asked for (see `read_index`); data routes answer HTML only
    to a client that ranks it above JSON.
    """
    request = Request(scope)
    if path == "/":
        return not wants_json(request)
    return prefers_html(request)


def _to_sign_in(request: Request, path: str) -> RedirectResponse:
    mount = mount_prefix(request)
    back = mount + path + (f"?{request.url.query}" if request.url.query else "")
    return RedirectResponse(f"{mount}/sign-in?{urllib.parse.urlencode({'next': back})}", status_code=303)


def _served(scope: Scope) -> bool:
    """Whether a route of the application matches the request, by path whatever the method."""
    application: Starlette = scope["app"]
    return any(route.matches(scope)[0] is not Match.NONE for route in application.routes)


def _refuse(status: int, error_id: str, code: str, message: str) -> JSONResponse:
    # `detail` matches FastAPI's HTTPException shape; `code` and `message` are the openEO error
    # fields, so openEO clients show the reason rather than a bare status.
    headers = {"WWW-Authenticate": "Bearer"} if status == 401 else None
    content = {"id": error_id, "code": code, "message": message, "detail": message}
    return JSONResponse(status_code=status, content=content, headers=headers)


def log_rejected_credential() -> None:
    """Log rejected credentials at most once a minute, so a client retrying a bad token cannot flood the log."""
    global _failures_since_log, _last_failure_log
    _failures_since_log += 1
    now = time.monotonic()
    if now - _last_failure_log >= _FAILURE_LOG_INTERVAL:
        logger.warning("Rejected %d request(s) with an invalid credential", _failures_since_log)
        _failures_since_log = 0
        _last_failure_log = now
