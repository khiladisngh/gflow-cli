"""``read_project_listing`` (#1361): the routed reply is parsed before the tab is answered, and
the fetch waits only for what is left of the budget."""

from __future__ import annotations

import json
from typing import Any

import pytest

from gflow_cli.api.transports import _mc_submit_observe as obs

PAYLOAD = [["listing"]]
BODY = ")]}'\n\n" + json.dumps([["wrb.fr", "Zzl0ze", json.dumps(PAYLOAD), None, None, "generic"]])


class _Response:
    async def text(self) -> str:
        return BODY


class _Route:
    def __init__(self) -> None:
        self.timeouts: list[float] = []

    async def fetch(self, *, timeout: float) -> _Response:
        self.timeouts.append(timeout)
        return _Response()

    async def fulfill(self, **_kw: Any) -> None:
        raise RuntimeError("Target page, context or browser has been closed")

    async def continue_(self) -> None:
        return None


class _Tab:
    def __init__(self, route: _Route) -> None:
        self.route_obj, self.handler = route, None

    async def route(self, _matcher: Any, handler: Any) -> None:
        self.handler = handler

    async def goto(self, _url: str, **_kw: Any) -> None:
        assert self.handler is not None
        await self.handler(self.route_obj)

    async def unroute_all(self, **_kw: Any) -> None: ...

    async def close(self) -> None: ...


class _Context:
    def __init__(self, tab: _Tab) -> None:
        self.tab = tab

    async def new_page(self) -> _Tab:
        return self.tab


class _Page:
    def __init__(self, tab: _Tab) -> None:
        self.context = _Context(tab)


@pytest.mark.asyncio
async def test_a_failed_fulfil_keeps_the_listing_and_the_fetch_gets_the_budget_left() -> None:
    route = _Route()
    listing = await obs.read_project_listing(_Page(_Tab(route)), "p", budget_s=5.0)  # type: ignore[arg-type]

    assert listing == PAYLOAD
    [timeout] = route.timeouts
    assert 1.0 <= timeout <= 5000.0
