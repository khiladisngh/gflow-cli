"""#1067: a tile made seconds ago is not on the project grid's load-time listing yet.

The upscale used to wait 30 s on a grid that could never gain it, then report selector
drift (exit 23); a 20 s pause before the call, or a cold run, passed. Reloading inside
the wait is what lists it."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import pytest

from gflow_cli.api.transports import migrated_upscale as mu

_MEDIA = "11111111-1111-1111-1111-111111111111"


class _Mouse:
    def __init__(self) -> None:
        self.wheels = 0

    async def move(self, _x: float, _y: float) -> None: ...

    async def wheel(self, _dx: float, _dy: float) -> None:
        self.wheels += 1


class _Tile:
    """``page.locator(tile)``: mounted once the grid has been wheeled ``mounts_after`` times."""

    def __init__(self, page: _Page) -> None:
        self.page = page

    @property
    def first(self) -> _Tile:
        return self

    async def count(self) -> int:
        m = self.page.mounts_after
        return int(m is not None and self.page.mouse.wheels >= m)

    async def scroll_into_view_if_needed(self, **_k: Any) -> None: ...

    async def click(self, *, timeout: int | None = None) -> None: ...


class _Page:
    url = "https://flow.google.com/project/p"
    viewport_size = {"width": 1280, "height": 800}

    def __init__(self, mounts_after: int | None = None, *, grid_moves: bool = True) -> None:
        self.reloads, self.mounts_after, self.mouse = 0, mounts_after, _Mouse()
        self.grid_moves = grid_moves

    async def evaluate(self, _js: str, _arg: Any = None) -> str:
        return str(self.mouse.wheels if self.grid_moves else 0)  # the grid's scroll offset

    def locator(self, _sel: str) -> _Tile:
        return _Tile(self)

    async def goto(self, url: str, **_k: Any) -> None: ...

    async def reload(self, **_k: Any) -> None:
        self.reloads += 1

    async def wait_for_timeout(self, _ms: int) -> None: ...


@pytest.mark.asyncio
async def test_a_tile_below_the_rendered_grid_is_found_by_scrolling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A large project renders only the top of its grid; the rest mounts as it is scrolled."""
    page = _Page(mounts_after=3)

    async def nothing(*_a: Any, **_k: Any) -> None: ...

    monkeypatch.setattr(mu, "wait_for_or_none", nothing)
    monkeypatch.setattr(mu, "click_download_button", nothing)
    monkeypatch.setattr(mu, "raise_if_known_landing", nothing)
    await mu.open_tile_download_menu(
        page,  # type: ignore[arg-type]
        project_id="p",
        media_id=_MEDIA,
        tile_selector="img",
        tile_timeout_ms=30_000,
        kind="image",
        prefix="migrated upscale",
        route="upsampleImage",
    )
    assert (page.mouse.wheels, page.reloads) == (3, 0)


@pytest.mark.asyncio
async def test_a_tile_listed_only_after_a_reload_is_found(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    page = _Page()
    tile = MagicMock()

    async def click(**_: object) -> None: ...

    tile.click = click

    async def listed_after_one_reload(p: _Page, _sel: str, _ms: int) -> Any:
        return tile if p.reloads else None

    async def nothing(*_a: Any, **_k: Any) -> None: ...

    monkeypatch.setattr(mu, "wait_for_or_none", listed_after_one_reload)
    monkeypatch.setattr(mu, "click_download_button", nothing)
    monkeypatch.setattr(mu, "raise_if_known_landing", nothing)
    await mu.open_tile_download_menu(
        page,  # type: ignore[arg-type]
        project_id="p",
        media_id=_MEDIA,
        tile_selector="img",
        tile_timeout_ms=30_000,
        kind="image",
        prefix="migrated upscale",
        route="upsampleImage",
    )
    assert page.reloads == 1


@pytest.mark.asyncio
async def test_the_video_budget_gets_one_reload_then_reports_drift(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Video upscale's 15 s tile budget is two grid loads: one reload, then exit 23."""
    from gflow_cli.errors import UiSelectorDriftError

    page = _Page()

    async def never(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr(mu, "wait_for_or_none", never)
    monkeypatch.setattr(mu, "raise_if_known_landing", never)
    with pytest.raises(UiSelectorDriftError):
        await mu.open_tile_download_menu(
            page,  # type: ignore[arg-type]
            project_id="p",
            media_id=_MEDIA,
            tile_selector="video",
            tile_timeout_ms=15_000,
            kind="video",
            prefix="migrated video upscale",
            route="video_upscale",
        )
    assert page.reloads == 1


@pytest.mark.asyncio
async def test_scrolling_stops_at_the_end_of_a_grid_that_no_longer_moves(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A grid whose scroll offset stops changing has no more tiles to mount: stop wheeling."""
    from gflow_cli.errors import UiSelectorDriftError

    page = _Page(grid_moves=False)

    async def never(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr(mu, "wait_for_or_none", never)
    monkeypatch.setattr(mu, "raise_if_known_landing", never)
    with pytest.raises(UiSelectorDriftError):
        await mu.open_tile_download_menu(
            page,  # type: ignore[arg-type]
            project_id="p",
            media_id=_MEDIA,
            tile_selector="img",
            tile_timeout_ms=30_000,
            kind="image",
            prefix="migrated upscale",
            route="upsampleImage",
        )
    assert page.mouse.wheels == 1 + mu.TILE_SCROLL_STILL_STEPS
    assert page.reloads == 2  # the scroll spent none of the reload budget


@pytest.mark.asyncio
async def test_scrolling_ends_with_the_tile_budget() -> None:
    page = _Page()
    assert await mu.scroll_to_tile(page, "img", 0) is None  # type: ignore[arg-type]
    assert page.mouse.wheels == 0
