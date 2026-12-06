"""Who is viewing and what they may do, for the web app: `GET /account`.

The web app shows or hides its actions from this, as the server-rendered pages did from the
same rule (`actions_closed`). The server enforces access on every route regardless
(`auth/route_table.py`); this only saves a visitor from forms they cannot use.
"""

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, Request, Response
from pydantic import BaseModel

from open_geo_service import config as api_config
from open_geo_service.auth.middleware import principal_of
from open_geo_service.auth.tokens import Principal, Tier, authentication_on

router = APIRouter(tags=["System"])

ActionsClosed = Literal["read-only", "sign-in"]
TierName = Literal["public", "authenticated", "operator"]
_TIER_NAMES: dict[Tier, TierName] = {
    Tier.PUBLIC: "public",
    Tier.AUTHENTICATED: "authenticated",
    Tier.OPERATOR: "operator",
}


class AccountView(BaseModel):
    """The caller as the web interface shows them."""

    authentication: bool
    """Whether this instance asks anyone to sign in; with it off everyone may do everything."""
    signed_in: bool
    name: str | None
    """The token id or username the header shows; None when not signed in."""
    tier: TierName
    actions_closed: ActionsClosed | None
    """Why the caller cannot ingest, sync, schedule or change pipelines: the instance is
    read-only, or the caller must sign in as an operator; None when they can."""


def actions_closed(principal: Principal) -> ActionsClosed | None:
    """Why `principal` cannot use the operator actions, or None when it can.

    Every action the web interface offers goes to an operator route, so the operator tier is
    what decides.
    """
    if api_config.is_read_only():
        return "read-only"
    if authentication_on() and principal.tier < Tier.OPERATOR:
        return "sign-in"
    return None


@router.get("/account")
def account(request: Request, response: Response) -> AccountView:
    """Who the caller is, by session cookie or token, and whether they may use the operator actions."""
    # One caller's answer, which changes on sign-in and sign-out: never kept by any cache.
    response.headers["Cache-Control"] = "no-store"
    principal = principal_of(request)
    on = authentication_on()
    signed_in = on and principal.tier > Tier.PUBLIC
    return AccountView(
        authentication=on,
        signed_in=signed_in,
        name=principal.label if signed_in else None,
        tier=_TIER_NAMES[principal.tier],
        actions_closed=actions_closed(principal),
    )
