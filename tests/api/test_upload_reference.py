"""Upload a local reference once and get the handle to mention it in place (#913, PR C)."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from gflow_cli.api.image import ImageRef
from gflow_cli.api.transports import _mc_direct_command, _mc_editor_gate, migrated_composer
from gflow_cli.api.transports._mc_common import (
    AGENT_MODE_CHIP_ANY,
    EMPTY_CHIP,
    READY_ANCHOR,
    TOOLBAR_ADD,
)
from gflow_cli.api.transports.ui_automation import UiAutomationTransport

_PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 64


class _Page:
    def __init__(self, url: str) -> None:
        self.url = url


def _transport(url: str, monkeypatch: pytest.MonkeyPatch) -> UiAutomationTransport:
    t = UiAutomationTransport()
    t._setup_done = True  # noqa: SLF001
    t._page = _Page(url)  # type: ignore[assignment]  # noqa: SLF001
    monkeypatch.setattr(t, "park_deferred_page", AsyncMock())
    monkeypatch.setattr(t, "_park_composer_page", AsyncMock())
    monkeypatch.setattr(
        migrated_composer.MigratedComposer, "ensure_upload_surface", AsyncMock()
    )
    monkeypatch.setattr(
        migrated_composer.MigratedComposer,
        "upload",
        AsyncMock(return_value=("media-1", "photo-1a2b3c4d.png")),
    )
    return t


async def test_flow_google_com_uploads_through_the_composer(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    t = _transport("https://flow.google.com/project/p", monkeypatch)
    ref = await t.upload_reference(project_id="p", path=tmp_path / "photo.png")
    assert ref == ImageRef(name="media-1", display_name="photo-1a2b3c4d.png", in_project=True)
    t._park_composer_page.assert_awaited()  # type: ignore[attr-defined]  # noqa: SLF001


async def test_labs_routing_leaves_the_upload_to_rest(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("GFLOW_CLI_FLOW_HOST", "labs.google")
    from gflow_cli.config import reset_settings

    reset_settings()
    t = _transport("https://labs.google/fx/tools/flow/project/p", monkeypatch)
    assert await t.upload_reference(project_id="p", path=tmp_path / "photo.png") is None
    migrated_composer.MigratedComposer.upload.assert_not_awaited()  # type: ignore[attr-defined]


async def _client_with(transport: Any) -> Any:
    from gflow_cli.api.client import FlowApiClient

    client = FlowApiClient.__new__(FlowApiClient)
    client.transport = transport
    return client


async def test_the_client_prefers_the_transport_handle(tmp_path: Path) -> None:
    photo = tmp_path / "photo.png"
    photo.write_bytes(_PNG)
    handle = ImageRef(name="media-1", display_name="photo.png", in_project=True)
    transport = MagicMock()
    transport.upload_reference = AsyncMock(return_value=handle)
    client = await _client_with(transport)
    client.upload_image = AsyncMock()
    assert await client.upload_reference("p", photo) == handle
    client.upload_image.assert_not_awaited()


async def test_the_client_falls_back_to_rest_and_checks_the_file_first(tmp_path: Path) -> None:
    photo = tmp_path / "photo.png"
    photo.write_bytes(_PNG)
    transport = MagicMock()
    transport.upload_reference = AsyncMock(return_value=None)
    client = await _client_with(transport)
    client.upload_image = AsyncMock(return_value=MagicMock(name="asset", display_name="photo.png"))
    client.upload_image.return_value.name = "asset-1"
    ref = await client.upload_reference("p", photo)
    assert (ref.name, ref.in_project) == ("asset-1", True)

    secret = tmp_path / "id_rsa"
    secret.write_text("-----BEGIN OPENSSH PRIVATE KEY-----", encoding="utf-8")
    with pytest.raises(ValueError, match="Not a supported image"):
        await client.upload_reference("p", secret)


class _FakeLocator:
    def __init__(
        self,
        *,
        visible: bool = False,
        present: bool | None = None,
        wait_error: Exception | None = None,
        click_errors: list[Exception] | None = None,
        on_click: Any = None,
    ) -> None:
        self._visible = visible
        self._present = visible if present is None else present
        self._wait_error = wait_error
        self._click_errors = list(click_errors or [])
        self._on_click = on_click
        self.clicked = False
        self.click_count = 0

    @property
    def first(self) -> _FakeLocator:
        return self

    @property
    def last(self) -> _FakeLocator:
        return self

    def or_(self, other: _FakeLocator) -> _FakeLocator:
        return _FakeLocator(
            visible=self._visible or other._visible,
            present=self._present or other._present,
            wait_error=self._wait_error if self._wait_error is not None else other._wait_error,
        )

    def filter(self, *, visible: bool | None = None) -> _FakeLocator:
        return self

    async def count(self) -> int:
        return 1 if self._present else 0

    async def is_visible(self) -> bool:
        return self._visible

    async def click(self, **_: Any) -> None:
        self.click_count += 1
        if self._click_errors:
            err = self._click_errors.pop(0)
            raise err
        self.clicked = True
        if self._on_click is not None:
            self._on_click()

    async def wait_for(self, *, state: str = "visible", **_: Any) -> None:
        if self._wait_error is not None:
            raise self._wait_error
        if state == "visible" and not self._visible:
            raise RuntimeError("not visible")
        if state == "hidden" and self._visible:
            raise RuntimeError("still visible")


class _FakeFileChooserCtx:
    def __init__(self, chooser: Any) -> None:
        self._chooser = chooser

    @property
    async def value(self) -> Any:
        return self._chooser

    async def __aenter__(self) -> _FakeFileChooserCtx:
        return self

    async def __aexit__(self, *_: Any) -> None:
        return None


class _SurfacePage(_Page):
    def __init__(
        self,
        url: str,
        *,
        locators: dict[str, _FakeLocator],
        chooser: Any = None,
        on_key: Any = None,
    ) -> None:
        super().__init__(url)
        self.reload = AsyncMock()
        self._locators = locators
        self._chooser = chooser if chooser is not None else MagicMock(name="file_chooser")
        self.seen_selectors: list[str] = []
        self.keyboard = MagicMock()
        self.keyboard.press = AsyncMock(side_effect=on_key)

    def locator(self, selector: str) -> _FakeLocator:
        self.seen_selectors.append(selector)
        return self._locators.get(selector, _FakeLocator(visible=False))

    def expect_file_chooser(self, **_: Any) -> _FakeFileChooserCtx:
        return _FakeFileChooserCtx(self._chooser)


async def test_upload_reference_succeeds_on_agent_only_surface_without_reload(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Uploads never invoke agent chat or classic settings, so agent_only is accepted."""
    monkeypatch.setenv("GFLOW_CLI_AGENT_CENTRIC_COMPOSER", "0")
    from gflow_cli.config import reset_settings

    reset_settings()
    t = UiAutomationTransport()
    t._setup_done = True  # noqa: SLF001
    prompt_add = _FakeLocator(visible=True)
    popover_upload = _FakeLocator(visible=True)
    page = _SurfacePage(
        "https://flow.google.com/project/p",
        locators={
            _mc_direct_command.PROMPT_BOX_ADD: prompt_add,
            _mc_direct_command.POPOVER_UPLOAD_BUTTON: popover_upload,
            TOOLBAR_ADD: _FakeLocator(visible=False),
            EMPTY_CHIP: _FakeLocator(visible=False),
            READY_ANCHOR: _FakeLocator(visible=False),
            AGENT_MODE_CHIP_ANY: _FakeLocator(visible=False),
        },
    )
    t._page = page  # type: ignore[assignment]  # noqa: SLF001
    monkeypatch.setattr(t, "park_deferred_page", AsyncMock())
    monkeypatch.setattr(t, "_park_composer_page", AsyncMock())
    monkeypatch.setattr(_mc_editor_gate.EditorGateMixin, "_dismiss_dialog", AsyncMock())
    monkeypatch.setattr(_mc_editor_gate.EditorGateMixin, "_dismiss_cookie_bar", AsyncMock())

    async def _fake_upload(
        _self: Any, p: Any, _pid: str, _path: Path
    ) -> tuple[str, str]:
        chooser, opened_popover = await _mc_direct_command.open_upload_chooser(p)
        assert chooser is not None and opened_popover is True
        return ("media-agent-only", "photo-agentonly.png")

    monkeypatch.setattr(migrated_composer.MigratedComposer, "upload", _fake_upload)
    ref = await t.upload_reference(project_id="p", path=tmp_path / "photo.png")
    assert ref == ImageRef(
        name="media-agent-only", display_name="photo-agentonly.png", in_project=True
    )
    assert prompt_add.clicked is True
    assert popover_upload.clicked is True
    page.reload.assert_not_awaited()


async def test_upload_reference_succeeds_on_agent_centric_surface_without_opt_in(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Agent-centric layouts allow uploads with GFLOW_CLI_AGENT_CENTRIC_COMPOSER=0."""
    monkeypatch.setenv("GFLOW_CLI_AGENT_CENTRIC_COMPOSER", "0")
    from gflow_cli.config import reset_settings

    reset_settings()
    t = UiAutomationTransport()
    t._setup_done = True  # noqa: SLF001
    prompt_add = _FakeLocator(visible=True)
    popover_upload = _FakeLocator(visible=True)
    page = _SurfacePage(
        "https://flow.google.com/project/p",
        locators={
            _mc_direct_command.DIRECT_COMMAND_ANCHOR: _FakeLocator(visible=True),
            READY_ANCHOR: _FakeLocator(visible=False, present=True),
            AGENT_MODE_CHIP_ANY: _FakeLocator(visible=False),
            _mc_direct_command.PROMPT_BOX_ADD: prompt_add,
            _mc_direct_command.POPOVER_UPLOAD_BUTTON: popover_upload,
            TOOLBAR_ADD: _FakeLocator(visible=False),
            EMPTY_CHIP: _FakeLocator(visible=False),
        },
    )
    t._page = page  # type: ignore[assignment]  # noqa: SLF001
    monkeypatch.setattr(t, "park_deferred_page", AsyncMock())
    monkeypatch.setattr(t, "_park_composer_page", AsyncMock())
    monkeypatch.setattr(_mc_editor_gate.EditorGateMixin, "_dismiss_dialog", AsyncMock())
    monkeypatch.setattr(_mc_editor_gate.EditorGateMixin, "_dismiss_cookie_bar", AsyncMock())

    async def _fake_upload(
        _self: Any, p: Any, _pid: str, _path: Path
    ) -> tuple[str, str]:
        chooser, opened_popover = await _mc_direct_command.open_upload_chooser(p)
        assert chooser is not None and opened_popover is True
        return ("media-ac", "photo-ac.png")

    monkeypatch.setattr(migrated_composer.MigratedComposer, "upload", _fake_upload)
    ref = await t.upload_reference(project_id="p", path=tmp_path / "photo.png")
    assert ref == ImageRef(name="media-ac", display_name="photo-ac.png", in_project=True)
    assert prompt_add.clicked is True
    assert popover_upload.clicked is True
    page.reload.assert_not_awaited()


async def test_ensure_upload_surface_navigates_and_raises_drift_when_no_trigger(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from playwright.async_api import TimeoutError as PlaywrightTimeoutError

    from gflow_cli.errors import UiSelectorDriftError

    page = _SurfacePage(
        "about:blank",
        locators={
            _mc_direct_command.PROMPT_BOX_ADD: _FakeLocator(
                wait_error=PlaywrightTimeoutError("timed out")
            ),
            TOOLBAR_ADD: _FakeLocator(visible=False),
            EMPTY_CHIP: _FakeLocator(visible=False),
            READY_ANCHOR: _FakeLocator(visible=False),
        },
    )
    goto = AsyncMock()
    landing = AsyncMock()
    monkeypatch.setattr(_mc_editor_gate, "goto_migrated", goto)
    monkeypatch.setattr(_mc_editor_gate, "raise_if_known_landing", landing)
    monkeypatch.setattr(_mc_editor_gate.EditorGateMixin, "_dismiss_dialog", AsyncMock())
    monkeypatch.setattr(_mc_editor_gate.EditorGateMixin, "_dismiss_cookie_bar", AsyncMock())

    with pytest.raises(UiSelectorDriftError, match="no upload trigger"):
        await migrated_composer.MigratedComposer().ensure_upload_surface(
            page, "proj-1", timeout_s=0.1  # type: ignore[arg-type]
        )
    goto.assert_awaited_once()
    assert goto.await_args.kwargs["at"] == "migrated.ensure_upload_surface"
    landing.assert_awaited_once()
    # Each selector (including xpath= TOOLBAR_ADD) must be passed separately to page.locator().
    assert page.seen_selectors == [
        _mc_direct_command.WALKTHROUGH_SHIELD,
        _mc_direct_command.PROMPT_BOX_ADD,
        TOOLBAR_ADD,
        EMPTY_CHIP,
        READY_ANCHOR,
    ]
    assert not any("," in sel and "xpath=" in sel for sel in page.seen_selectors)


async def test_open_upload_chooser_falls_back_to_popover_when_toolbar_add_missing() -> None:
    prompt_add = _FakeLocator(visible=True)
    popover_upload = _FakeLocator(visible=True)
    chooser_obj = MagicMock(name="chooser")
    page = _SurfacePage(
        "https://flow.google.com/project/p",
        locators={
            _mc_direct_command.DIRECT_COMMAND_ANCHOR: _FakeLocator(visible=False),
            TOOLBAR_ADD: _FakeLocator(visible=False),
            _mc_direct_command.PROMPT_BOX_ADD: prompt_add,
            _mc_direct_command.POPOVER_UPLOAD_BUTTON: popover_upload,
        },
        chooser=chooser_obj,
    )

    chooser, opened_popover = await _mc_direct_command.open_upload_chooser(
        page  # type: ignore[arg-type]
    )
    assert chooser is chooser_obj
    assert opened_popover is True
    assert prompt_add.clicked is True
    assert popover_upload.clicked is True


async def test_dismiss_walkthrough_overlay_absent_returns_false() -> None:
    page = _SurfacePage("https://flow.google.com/project/p", locators={})
    assert (
        await _mc_direct_command.dismiss_walkthrough_overlay(page)  # type: ignore[arg-type]
        is False
    )


async def test_dismiss_walkthrough_overlay_clicks_transparent_button() -> None:
    shield = _FakeLocator(visible=True)

    def _hide() -> None:
        shield._visible = False

    skip_btn = _FakeLocator(visible=True, on_click=_hide)
    page = _SurfacePage(
        "https://flow.google.com/project/p",
        locators={
            _mc_direct_command.WALKTHROUGH_SHIELD: shield,
            _mc_direct_command._WALKTHROUGH_DISMISS_SELECTORS[0]: skip_btn,  # noqa: SLF001
        },
    )
    assert (
        await _mc_direct_command.dismiss_walkthrough_overlay(page)  # type: ignore[arg-type]
        is True
    )
    assert skip_btn.clicked is True
    assert shield._visible is False


async def test_dismiss_walkthrough_overlay_escape_and_fallback_button() -> None:
    # Escape dismisses when no transparent/close button exists.
    shield_esc = _FakeLocator(visible=True)
    page_esc = _SurfacePage(
        "https://flow.google.com/project/p",
        locators={_mc_direct_command.WALKTHROUGH_SHIELD: shield_esc},
        on_key=lambda _k: setattr(shield_esc, "_visible", False),
    )
    assert (
        await _mc_direct_command.dismiss_walkthrough_overlay(page_esc)  # type: ignore[arg-type]
        is True
    )
    page_esc.keyboard.press.assert_awaited_once_with("Escape")

    # Fallback primary button dismisses when Escape leaves the shield visible.
    shield_fb = _FakeLocator(visible=True)
    fb_btn = _FakeLocator(visible=True, on_click=lambda: setattr(shield_fb, "_visible", False))
    page_fb = _SurfacePage(
        "https://flow.google.com/project/p",
        locators={
            _mc_direct_command.WALKTHROUGH_SHIELD: shield_fb,
            _mc_direct_command._WALKTHROUGH_FALLBACK_BUTTON: fb_btn,  # noqa: SLF001
        },
    )
    assert (
        await _mc_direct_command.dismiss_walkthrough_overlay(page_fb)  # type: ignore[arg-type]
        is True
    )
    assert fb_btn.clicked is True


async def test_open_popover_upload_chooser_retries_once_after_walkthrough(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from playwright.async_api import TimeoutError as PlaywrightTimeoutError

    prompt_add = _FakeLocator(
        visible=True,
        click_errors=[PlaywrightTimeoutError("walkthrough-click-shield intercepts pointer events")],
    )
    popover_upload = _FakeLocator(visible=True)
    chooser_obj = MagicMock(name="chooser")
    page = _SurfacePage(
        "https://flow.google.com/project/p",
        locators={
            _mc_direct_command.PROMPT_BOX_ADD: prompt_add,
            _mc_direct_command.POPOVER_UPLOAD_BUTTON: popover_upload,
        },
        chooser=chooser_obj,
    )
    dismiss = AsyncMock(return_value=True)
    monkeypatch.setattr(_mc_direct_command, "dismiss_walkthrough_overlay", dismiss)

    chooser = await _mc_direct_command._open_popover_upload_chooser(page)  # type: ignore[arg-type]  # noqa: SLF001
    assert chooser is chooser_obj
    assert prompt_add.click_count == 2
    assert dismiss.await_count == 2


async def test_open_popover_upload_chooser_raises_drift_when_retry_times_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from playwright.async_api import TimeoutError as PlaywrightTimeoutError

    from gflow_cli.errors import UiSelectorDriftError

    prompt_add = _FakeLocator(
        visible=True,
        click_errors=[
            PlaywrightTimeoutError("blocked 1"),
            PlaywrightTimeoutError("blocked 2"),
        ],
    )
    page = _SurfacePage(
        "https://flow.google.com/project/p",
        locators={_mc_direct_command.PROMPT_BOX_ADD: prompt_add},
    )
    dismiss = AsyncMock(return_value=False)
    monkeypatch.setattr(_mc_direct_command, "dismiss_walkthrough_overlay", dismiss)

    with pytest.raises(UiSelectorDriftError, match="did not accept a click"):
        await _mc_direct_command._open_popover_upload_chooser(page)  # type: ignore[arg-type]  # noqa: SLF001
    assert prompt_add.click_count == 2
    assert dismiss.await_count == 2


async def test_a_drift_during_an_upload_reports_nothing_charged(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """#1320: uploading a reference is never a billed generation."""
    from gflow_cli.errors import UiSelectorDriftError

    t = _transport("https://flow.google.com/project/p", monkeypatch)
    monkeypatch.setattr(
        migrated_composer.MigratedComposer,
        "upload",
        AsyncMock(side_effect=UiSelectorDriftError(detail="upload chip missing")),
    )
    with pytest.raises(UiSelectorDriftError) as info:
        await t.upload_reference(project_id="p", path=tmp_path / "photo.png")
    assert info.value.charged == "no"
