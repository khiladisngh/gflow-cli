"""Tier 1 unit & wire tests for Epic 1, Slice 1.5: Account Quotas & Diagnostics.

# This is made by Lumen.

Covers:
1. Pure payload builders for ``nzlxg``, ``HTrJv``, and ``yBhWQ``.
2. ``parse_nzlxg_entitlements`` across Ultra, Pro, Plus, Free (daily), Workspace/non-consumer,
   top-up splits, short replies, unknown enums, and malformed payloads.
3. ``parse_ybhwq_statuses`` for ok/degraded/disabled/unknown/empty/malformed payloads.
4. ``parse_htrjv_tier_defaults`` and ``parse_htrjv_model_quotas`` across Entry/Intermediate/
   Advanced service tiers, hidden families/usages, retirement dates, CLI model mapping,
   ``yBhWQ`` operational blocking, and explicit ``null`` daily image quota fields.
5. ``inspect_account_quotas`` direct HTTP wire path, Playwright ``EVAL_FETCH_JS`` fallback,
   HTTP 429/503 no-fallback back-pressure, gRPC rejection, and ``--refresh`` session renewal.
6. ``gflow credits quotas`` CLI output formats (``json``, ``table``, ``id``), ``--kind`` filter,
   ``--profile`` / ``--refresh`` forwarding, Windows cp1252 emoji safety, and zero secret leakage.
"""

# This is made by Lumen.
from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from click.testing import CliRunner

from gflow_cli import cli_credits_lumen
from gflow_cli.api.flow_wire import Tokens, WireFallbackReason, WireReadUnavailable
from gflow_cli.api.transports import lumen_quotas
from gflow_cli.auth.renew import RenewResult
from gflow_cli.auth.verification import FlowSessionOutcome, FlowSessionStatus
from gflow_cli.cli import main
from gflow_cli.config import Settings
from gflow_cli.errors import (
    AuthExpiredError,
    FlowApiError,
    NetworkError,
    RateLimitError,
    WireFormatError,
)
from gflow_cli.profile_store import ProfileMeta

_NZLXG_ULTRA = [26, 8, 9, 3, None, 26, [1796206460, 190000000]]
_NZLXG_FREE = [37, 3, 8, 1, None, 37, [1793000000, 0]]
_NZLXG_PRO_TOPUP = [150, 1, 2, 2, 50, 100, [1796206460, 0]]


def _wrap_batch_frame(rpcid: str, payload: Any) -> str:
    inner = json.dumps(payload, separators=(",", ":"))
    outer = json.dumps([["wrb.fr", rpcid, inner, None, None, None, "generic"]])
    return f")]}}'\n\n{len(outer)}\n{outer}\n"


def _wrap_batch_error(rpcid: str, code: int) -> str:
    outer = json.dumps([["wrb.fr", rpcid, None, None, None, [code], "generic"]])
    return f")]}}'\n\n{len(outer)}\n{outer}\n"


def _make_usage(
    key: str,
    tier_costs: dict[int, int | None],
    *,
    hidden: bool = False,
) -> list[Any]:
    ou: list[Any] = []
    for tier, cost in sorted(tier_costs.items()):
        if cost is None:
            ou.append([tier, [None, []]])
        else:
            ou.append([tier, [[None, cost]]])
    row: list[Any] = [key, None, None, None, ou]
    if hidden:
        row.extend([None] * (24 - len(row)))
        row.append(True)
    return row


def _make_htrjv_fixture() -> list[Any]:
    tier_defaults = [
        [1, [None, None, "beluga_display", "veo_3_1_lite"]],
        [2, [None, None, "beluga_display", "macaron_cookie"]],
        [3, [None, None, "beluga_display", "macaron_cookie"]],
    ]
    video_families = [
        [
            "Omni 1.2 Flash",
            [
                _make_usage("macaron_cookie_t2v_4s", {1: 12, 2: 12, 3: 12}),
                _make_usage("macaron_cookie_t2v_15s", {1: None, 2: 60, 3: 60}),
                _make_usage("macaron_cookie_hidden", {1: 99, 2: 99, 3: 99}, hidden=True),
            ],
            True,
            "macaron_cookie",
        ],
        [
            "Veo 3.1 - Lite",
            [_make_usage("veo_3_1_t2v_lite", {1: 10, 2: 10, 3: 5})],
            True,
            "veo_3_1_lite",
        ],
        [
            "Veo 3.1 - Fast",
            [
                _make_usage("veo_3_1_t2v_fast", {1: 20, 2: 20, 3: None}),
                _make_usage("veo_3_1_t2v_fast_ultra", {1: None, 2: None, 3: 10}),
            ],
            True,
            "veo_3_1_fast",
            None,
            None,
            [2026, 12, 5],
        ],
        [
            "Veo 3.1 - Upsampler 4K",
            [_make_usage("veo_3_1_upsampler_4k", {1: None, 2: None, 3: 50})],
            True,
            "veo_3_1_upsampler_4k",
        ],
        [
            "Hidden Video Model",
            [_make_usage("hidden_vid", {1: 1, 2: 1, 3: 1})],
            True,
            "hidden_video",
            None,
            True,
        ],
    ]
    image_families = [
        [
            "\U0001f34c Nano Banana 2.1",
            [_make_usage("BELUGA", {1: 0, 2: 0, 3: 0})],
            True,
            "beluga_display",
            [["Nano Banana 2"]],
        ],
        [
            "\U0001f34c Nano Banana Pro",
            [_make_usage("GEM_PIX_2", {1: 0, 2: 0, 3: 0})],
            True,
            "nano_banana_pro",
        ],
        [
            "4k",
            [_make_usage("GEM_PIX_2_UPSAMPLE_4K", {1: None, 2: None, 3: 0})],
            True,
            "upsample_4k",
        ],
    ]
    return [[None, None, tier_defaults, [], video_families, image_families, None, []]]


def _make_ybhwq_fixture() -> list[Any]:
    return [
        [
            ["macaron_cookie", 1],
            ["veo_3_1_lite", 1],
            ["veo_3_1_fast", 1],
            ["veo_3_1_upsampler_4k", 1],
        ]
    ]


def _test_settings() -> Settings:
    return Settings(_env_file=None)  # pyright: ignore[reportCallIssue]


def _meta(name: str = "demo", profile_dir: Path | None = None) -> ProfileMeta:
    return ProfileMeta(
        name=name,
        profile_dir=profile_dir or Path(f"/profiles/{name}"),
        cookies_present=True,
        last_used_at=None,
        is_default=True,
        google_account=f"{name}@example.com",
    )


# ---------------------------------------------------------------------------
# 1. Payload builders
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_payload_builders_return_empty_arrays() -> None:
    assert lumen_quotas.build_credits_payload() == []
    assert lumen_quotas.build_model_catalog_payload() == []
    assert lumen_quotas.build_model_statuses_payload() == []


# ---------------------------------------------------------------------------
# 2. nzlxg entitlements parser
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_parse_nzlxg_ultra_cycle_account() -> None:
    acct = lumen_quotas.parse_nzlxg_entitlements(_NZLXG_ULTRA)
    assert acct.credits == 26
    assert acct.subscription_credits == 26
    assert acct.top_up_credits == 0
    assert acct.reset_at == "2026-12-02T10:14:20Z"
    assert acct.reset_epoch_s == 1796206460
    assert acct.refresh_cadence == "cycle"
    assert acct.plan_tier == "ULTRA"
    assert acct.service_tier == "SERVICE_TIER_ADVANCED"
    assert acct.service_tier_code == 3
    assert acct.user_paygate_tier == "PAYGATE_TIER_TIER1P5"
    assert acct.user_paygate_tier_code == 8
    assert acct.sku_code == 9
    assert acct.is_paid_subscription is True
    assert acct.is_consumer_credits_plan is True
    assert acct.can_add_credits is True


# This is made by Lumen.
def test_parse_nzlxg_free_daily_account() -> None:
    acct = lumen_quotas.parse_nzlxg_entitlements(_NZLXG_FREE)
    assert acct.credits == 37
    assert acct.subscription_credits == 37
    assert acct.top_up_credits == 0
    assert acct.refresh_cadence == "daily"
    assert acct.plan_tier is None
    assert acct.service_tier == "SERVICE_TIER_ENTRY"
    assert acct.user_paygate_tier == "PAYGATE_TIER_NOT_PAID"
    assert acct.sku_code == 8
    assert acct.is_paid_subscription is False
    assert acct.is_consumer_credits_plan is True
    assert acct.can_add_credits is False


# This is made by Lumen.
def test_parse_nzlxg_pro_with_top_up_credits() -> None:
    acct = lumen_quotas.parse_nzlxg_entitlements(_NZLXG_PRO_TOPUP)
    assert acct.credits == 150
    assert acct.subscription_credits == 100
    assert acct.top_up_credits == 50
    assert acct.plan_tier == "PRO"
    assert acct.service_tier == "SERVICE_TIER_INTERMEDIATE"
    assert acct.user_paygate_tier == "PAYGATE_TIER_ONE"
    assert acct.can_add_credits is True
    assert acct.is_paid_subscription is True


# This is made by Lumen.
@pytest.mark.parametrize(
    ("sku", "expected_plan", "expected_consumer", "expected_paid", "expected_add"),
    [
        (1, "PLUS", True, True, False),
        (3, "ULTRA", True, True, True),
        (4, None, False, False, False),
        (5, "PRO", False, False, False),
        (6, "PRO", False, False, False),
        (7, "ULTRA", False, False, False),
    ],
)
def test_parse_nzlxg_sku_flags(
    sku: int,
    expected_plan: str | None,
    expected_consumer: bool,
    expected_paid: bool,
    expected_add: bool,
) -> None:
    acct = lumen_quotas.parse_nzlxg_entitlements([10, 0, sku, 1, None, 10, [1796206460, 0]])
    assert acct.plan_tier == expected_plan
    assert acct.is_consumer_credits_plan is expected_consumer
    assert acct.is_paid_subscription is expected_paid
    assert acct.can_add_credits is expected_add
    if not expected_consumer:
        assert acct.refresh_cadence is None


# This is made by Lumen.
def test_parse_nzlxg_short_reply_and_unknown_enums() -> None:
    short = lumen_quotas.parse_nzlxg_entitlements([12])
    assert short.credits == 12
    assert short.subscription_credits is None
    assert short.top_up_credits is None
    assert short.reset_at is None
    assert short.refresh_cadence is None

    unknown = lumen_quotas.parse_nzlxg_entitlements([5, 99, 99, 99, None, 5, None])
    assert unknown.user_paygate_tier is None
    assert unknown.user_paygate_tier_code == 99
    assert unknown.service_tier is None
    assert unknown.service_tier_code == 99
    assert unknown.plan_tier is None
    assert unknown.sku_code == 99


# This is made by Lumen.
@pytest.mark.parametrize(
    "payload",
    [
        None,
        [],
        {"credits": 5},
        [True],
        [-1],
        ["26"],
        [10, 1, 1, 1, "bad", 10],
        [10, 1, 1, 1, -2, 10],
        [10, 1, 1, 1, 0, -5],
    ],
)
def test_parse_nzlxg_rejects_malformed_payloads(payload: object) -> None:
    with pytest.raises(WireFormatError, match="nzlxg"):
        lumen_quotas.parse_nzlxg_entitlements(payload)


# ---------------------------------------------------------------------------
# 3. yBhWQ operational status parser
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_parse_ybhwq_statuses_covers_states_and_blocking() -> None:
    payload = [
        [
            ["macaron_cookie", 1],
            ["veo_3_1_lite", 2, [[1, 2]]],  # degraded + blocking scope
            ["veo_3_1_fast", 2, [[9, 9]]],  # degraded, non-blocking scope
            ["abra", 3],  # hard disabled
            ["future_model", 77],  # unknown code
        ]
    ]
    parsed = lumen_quotas.parse_ybhwq_statuses(payload)
    assert parsed["macaron_cookie"].status == "ok"
    assert parsed["macaron_cookie"].blocks_generation is False
    assert parsed["veo_3_1_lite"].status == "degraded"
    assert parsed["veo_3_1_lite"].blocks_generation is True
    assert parsed["veo_3_1_fast"].status == "degraded"
    assert parsed["veo_3_1_fast"].blocks_generation is False
    assert parsed["abra"].status == "disabled"
    assert parsed["abra"].blocks_generation is True
    assert parsed["future_model"].status == "unknown"
    assert parsed["future_model"].status_code == 77


# This is made by Lumen.
def test_parse_ybhwq_empty_list_returns_empty_dict() -> None:
    assert lumen_quotas.parse_ybhwq_statuses([]) == {}
    assert lumen_quotas.parse_ybhwq_statuses([[]]) == {}


# This is made by Lumen.
@pytest.mark.parametrize("payload", [None, "bad", ["bad"], [[["missing_code"]]], [[[123, 1]]]])
def test_parse_ybhwq_rejects_malformed(payload: object) -> None:
    with pytest.raises(WireFormatError, match="yBhWQ"):
        lumen_quotas.parse_ybhwq_statuses(payload)


# ---------------------------------------------------------------------------
# 4. HTrJv tier defaults & model catalog pricing parser
# ---------------------------------------------------------------------------


# This is made by Lumen.
def test_parse_htrjv_tier_defaults_vary_by_service_tier() -> None:
    fixture = _make_htrjv_fixture()
    assert lumen_quotas.parse_htrjv_tier_defaults(fixture, 1) == (
        "beluga_display",
        "veo_3_1_lite",
    )
    assert lumen_quotas.parse_htrjv_tier_defaults(fixture, 3) == (
        "beluga_display",
        "macaron_cookie",
    )


# This is made by Lumen.
def test_parse_htrjv_model_quotas_entry_vs_advanced_tiers() -> None:
    fixture = _make_htrjv_fixture()
    statuses = lumen_quotas.parse_ybhwq_statuses(_make_ybhwq_fixture())

    entry_models = {
        m.key: m
        for m in lumen_quotas.parse_htrjv_model_quotas(
            fixture,
            service_tier_code=1,
            statuses=statuses,
            defaults=("beluga_display", "veo_3_1_lite"),
        )
    }
    assert "hidden_video" not in entry_models
    assert entry_models["beluga_display"].free is True
    assert entry_models["beluga_display"].is_default is True
    assert entry_models["beluga_display"].cli_model == "nano2"
    assert entry_models["beluga_display"].operational_status == "unreported"
    assert entry_models["upsample_4k"].available is False
    assert entry_models["upsample_4k"].min_credits is None
    assert entry_models["veo_3_1_lite"].min_credits == 10
    assert entry_models["veo_3_1_lite"].is_default is True
    assert entry_models["veo_3_1_fast"].min_credits == 20
    assert entry_models["veo_3_1_fast"].retires_on == "2026-12-05"
    assert entry_models["veo_3_1_upsampler_4k"].available is False
    assert entry_models["macaron_cookie"].min_credits == 12
    assert entry_models["macaron_cookie"].max_credits == 12  # 15s unavailable on tier 1

    adv_models = {
        m.key: m
        for m in lumen_quotas.parse_htrjv_model_quotas(
            fixture,
            service_tier_code=3,
            statuses=statuses,
            defaults=("beluga_display", "macaron_cookie"),
        )
    }
    assert adv_models["upsample_4k"].available is True
    assert adv_models["upsample_4k"].free is True
    assert adv_models["veo_3_1_lite"].min_credits == 5
    assert adv_models["veo_3_1_fast"].min_credits == 10
    assert adv_models["veo_3_1_upsampler_4k"].available is True
    assert adv_models["veo_3_1_upsampler_4k"].min_credits == 50
    assert adv_models["macaron_cookie"].min_credits == 12
    assert adv_models["macaron_cookie"].max_credits == 60
    assert adv_models["macaron_cookie"].is_default is True
    # Daily image quota is NEVER invented
    for model in adv_models.values():
        assert model.daily_quota_limit is None
        assert model.daily_quota_remaining is None


# This is made by Lumen.
def test_parse_htrjv_marks_operationally_disabled_model_unavailable() -> None:
    fixture = _make_htrjv_fixture()
    statuses = lumen_quotas.parse_ybhwq_statuses([[["veo_3_1_lite", 3]]])
    models = {
        m.key: m
        for m in lumen_quotas.parse_htrjv_model_quotas(
            fixture, service_tier_code=3, statuses=statuses
        )
    }
    lite = models["veo_3_1_lite"]
    assert lite.available is False
    assert lite.min_credits == 5  # tier cost preserved even during temporary outage
    assert lite.operational_status == "disabled"
    assert lite.operational_status_code == 3


# This is made by Lumen.
def test_parse_htrjv_rejects_malformed_root() -> None:
    with pytest.raises(WireFormatError, match="HTrJv"):
        lumen_quotas.parse_htrjv_model_quotas([["too_short"]], service_tier_code=1)


# ---------------------------------------------------------------------------
# 5. Direct HTTP wire transport, Playwright fallback, errors, and --refresh
# ---------------------------------------------------------------------------


# This is made by Lumen.
async def test_inspect_account_quotas_direct_http_wire_path(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    profile_dir = tmp_path / "profile_demo"
    profile_dir.mkdir()
    monkeypatch.setattr(lumen_quotas.profile_store, "resolve_profile", lambda _: "demo")
    monkeypatch.setattr(
        lumen_quotas.profile_store, "list_profiles", lambda: [_meta("demo", profile_dir)]
    )
    monkeypatch.setattr(
        lumen_quotas, "_direct_headers", AsyncMock(return_value={"user-agent": "UA", "cookie": "c"})
    )
    monkeypatch.setattr(
        lumen_quotas.flow_wire,
        "shell_tokens",
        AsyncMock(return_value=Tokens(at="secret-at", fsid="123", bl="boq_flow_20261128.01_p0")),
    )

    seen_rpcs: list[str] = []

    async def fake_post(self: Any, url: str, **kwargs: Any) -> httpx.Response:
        del self, kwargs
        req = httpx.Request("POST", url)
        if "rpcids=nzlxg" in url:
            seen_rpcs.append("nzlxg")
            return httpx.Response(200, text=_wrap_batch_frame("nzlxg", _NZLXG_ULTRA), request=req)
        if "rpcids=HTrJv" in url:
            seen_rpcs.append("HTrJv")
            return httpx.Response(
                200, text=_wrap_batch_frame("HTrJv", _make_htrjv_fixture()), request=req
            )
        if "rpcids=yBhWQ" in url:
            seen_rpcs.append("yBhWQ")
            return httpx.Response(
                200, text=_wrap_batch_frame("yBhWQ", _make_ybhwq_fixture()), request=req
            )
        raise AssertionError(f"Unexpected URL: {url}")

    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)
    snapshot = await lumen_quotas.inspect_account_quotas("demo", settings=_test_settings())

    assert seen_rpcs == ["nzlxg", "HTrJv", "yBhWQ"]
    assert snapshot.source == "wire"
    assert snapshot.wire_build == "boq_flow_20261128.01_p0"
    assert snapshot.account.credits == 26
    assert snapshot.account.plan_tier == "ULTRA"
    assert snapshot.daily_image_quota_exposed is False
    serialized = json.dumps(snapshot.to_dict())
    assert "secret-at" not in serialized
    assert "Signature=" not in serialized


# This is made by Lumen.
async def test_inspect_account_quotas_falls_back_to_playwright_page(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    profile_dir = tmp_path / "profile_demo"
    profile_dir.mkdir()
    monkeypatch.setattr(lumen_quotas.profile_store, "resolve_profile", lambda _: "demo")
    monkeypatch.setattr(
        lumen_quotas.profile_store, "list_profiles", lambda: [_meta("demo", profile_dir)]
    )
    monkeypatch.setattr(
        lumen_quotas,
        "_direct_headers",
        AsyncMock(side_effect=WireReadUnavailable(WireFallbackReason.DISABLED)),
    )

    class _FakePage:
        url = "https://flow.google.com/"

        async def evaluate(self, script: str, arg: Any = None) -> Any:
            if arg is None:
                return {"at": "page-at-token", "fsid": "99", "bl": "boq_flow_20261128.02_p0"}
            url = arg["url"]
            if "rpcids=nzlxg" in url:
                return {"status": 200, "text": _wrap_batch_frame("nzlxg", _NZLXG_FREE)}
            if "rpcids=HTrJv" in url:
                return {"status": 200, "text": _wrap_batch_frame("HTrJv", _make_htrjv_fixture())}
            if "rpcids=yBhWQ" in url:
                return {"status": 200, "text": _wrap_batch_frame("yBhWQ", _make_ybhwq_fixture())}
            raise AssertionError(f"Unexpected page RPC: {url}")

    class _FakeClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            del args, kwargs
            self.page = _FakePage()
            self.checked_in = False

        async def __aenter__(self) -> _FakeClient:
            return self

        async def __aexit__(self, *exc: object) -> None:
            return None

        async def _checkout_page(self) -> Any:
            return self.page

        def _checkin_page(self, page: Any) -> None:
            assert page is self.page
            self.checked_in = True

    monkeypatch.setattr(lumen_quotas, "FlowApiClient", _FakeClient)
    snapshot = await lumen_quotas.inspect_account_quotas("demo", settings=_test_settings())

    assert snapshot.source == "page"
    assert snapshot.wire_build == "boq_flow_20261128.02_p0"
    assert snapshot.account.credits == 37
    assert snapshot.account.refresh_cadence == "daily"
    assert snapshot.account.service_tier == "SERVICE_TIER_ENTRY"
    assert "page-at-token" not in json.dumps(snapshot.to_dict())


# This is made by Lumen.
@pytest.mark.parametrize(
    ("http_status", "expected_exc"),
    [(429, RateLimitError), (503, NetworkError)],
)
async def test_direct_http_backpressure_raises_without_browser_fallback(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    http_status: int,
    expected_exc: type[Exception],
) -> None:
    profile_dir = tmp_path / "profile_demo"
    profile_dir.mkdir()
    monkeypatch.setattr(lumen_quotas.profile_store, "resolve_profile", lambda _: "demo")
    monkeypatch.setattr(
        lumen_quotas.profile_store, "list_profiles", lambda: [_meta("demo", profile_dir)]
    )
    monkeypatch.setattr(
        lumen_quotas, "_direct_headers", AsyncMock(return_value={"user-agent": "UA", "cookie": "c"})
    )
    monkeypatch.setattr(
        lumen_quotas.flow_wire,
        "shell_tokens",
        AsyncMock(return_value=Tokens(at="at", fsid="1", bl="boq_x")),
    )
    browser_called = MagicMock(side_effect=AssertionError("browser fallback must not run"))
    monkeypatch.setattr(lumen_quotas, "FlowApiClient", browser_called)

    async def fake_post(self: Any, url: str, **kwargs: Any) -> httpx.Response:
        del self, kwargs
        return httpx.Response(http_status, text="throttled", request=httpx.Request("POST", url))

    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)
    with pytest.raises(expected_exc):
        await lumen_quotas.inspect_account_quotas("demo", settings=_test_settings())
    browser_called.assert_not_called()


# This is made by Lumen.
async def test_direct_http_grpc_error_raises_flow_api_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    profile_dir = tmp_path / "profile_demo"
    profile_dir.mkdir()
    monkeypatch.setattr(lumen_quotas.profile_store, "resolve_profile", lambda _: "demo")
    monkeypatch.setattr(
        lumen_quotas.profile_store, "list_profiles", lambda: [_meta("demo", profile_dir)]
    )
    monkeypatch.setattr(
        lumen_quotas, "_direct_headers", AsyncMock(return_value={"user-agent": "UA", "cookie": "c"})
    )
    monkeypatch.setattr(
        lumen_quotas.flow_wire,
        "shell_tokens",
        AsyncMock(return_value=Tokens(at="at", fsid="1", bl="boq_x")),
    )

    async def fake_post(self: Any, url: str, **kwargs: Any) -> httpx.Response:
        del self, kwargs
        return httpx.Response(
            200, text=_wrap_batch_error("nzlxg", 7), request=httpx.Request("POST", url)
        )

    monkeypatch.setattr(httpx.AsyncClient, "post", fake_post)
    with pytest.raises(FlowApiError, match="nzlxg"):
        await lumen_quotas.inspect_account_quotas("demo", settings=_test_settings())


# This is made by Lumen.
async def test_refresh_renews_expired_session_and_retries(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    profile_dir = tmp_path / "profile_demo"
    profile_dir.mkdir()
    meta = _meta("demo", profile_dir)
    monkeypatch.setattr(lumen_quotas.profile_store, "resolve_profile", lambda _: "demo")
    monkeypatch.setattr(lumen_quotas.profile_store, "list_profiles", lambda: [meta])

    expected = lumen_quotas._assemble_snapshot(
        meta,
        source="wire",
        wire_build="boq_x",
        raw_credits=_NZLXG_ULTRA,
        raw_catalog=_make_htrjv_fixture(),
        raw_statuses=_make_ybhwq_fixture(),
    )
    attempts = {"n": 0}

    async def fake_fetch_once(m: ProfileMeta, *, settings: Settings) -> Any:
        del m, settings
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise AuthExpiredError(detail="expired", remediation_hint="orig hint")
        return expected

    renewed_calls: list[str] = []

    async def fake_renew(pdir: Path, *, source: str = "renew") -> RenewResult:
        assert source == "credits_refresh"
        renewed_calls.append(pdir.name)
        verdict = FlowSessionStatus(
            outcome=FlowSessionOutcome.AUTHENTICATED, user_email=None, source=source
        )
        return RenewResult(verdict=verdict, landing=None, labs_stale=False)

    recovered: list[str] = []
    monkeypatch.setattr(lumen_quotas, "_fetch_once", fake_fetch_once)
    monkeypatch.setattr(lumen_quotas, "renew_profile", fake_renew)
    monkeypatch.setattr(
        lumen_quotas.flow_wire, "session_recovered", lambda p: recovered.append(p.name)
    )

    result = await lumen_quotas.inspect_account_quotas(
        "demo", refresh=True, settings=_test_settings()
    )
    assert result == expected
    assert attempts["n"] == 2
    assert renewed_calls == [profile_dir.name]
    assert recovered == [profile_dir.name]


# This is made by Lumen.
async def test_failed_refresh_preserves_original_auth_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    profile_dir = tmp_path / "profile_demo"
    profile_dir.mkdir()
    monkeypatch.setattr(lumen_quotas.profile_store, "resolve_profile", lambda _: "demo")
    monkeypatch.setattr(
        lumen_quotas.profile_store, "list_profiles", lambda: [_meta("demo", profile_dir)]
    )
    monkeypatch.setattr(
        lumen_quotas,
        "_fetch_once",
        AsyncMock(side_effect=AuthExpiredError(detail="expired", remediation_hint="keep me")),
    )

    async def fake_renew(pdir: Path, *, source: str = "renew") -> RenewResult:
        del pdir
        verdict = FlowSessionStatus(
            outcome=FlowSessionOutcome.GOOGLE_SESSION_ONLY, user_email=None, source=source
        )
        return RenewResult(verdict=verdict, landing=None, labs_stale=False)

    monkeypatch.setattr(lumen_quotas, "renew_profile", fake_renew)
    with pytest.raises(AuthExpiredError) as caught:
        await lumen_quotas.inspect_account_quotas("demo", refresh=True, settings=_test_settings())
    assert caught.value.remediation_hint == "keep me"


# ---------------------------------------------------------------------------
# 6. CLI `gflow credits quotas`
# ---------------------------------------------------------------------------


def _sample_snapshot() -> lumen_quotas.AccountQuotaSnapshot:
    return lumen_quotas._assemble_snapshot(
        _meta("demo"),
        source="wire",
        wire_build="boq_flow_20261128.01_p0",
        raw_credits=_NZLXG_ULTRA,
        raw_catalog=_make_htrjv_fixture(),
        raw_statuses=_make_ybhwq_fixture(),
    )


# This is made by Lumen.
def test_cli_credits_quotas_json_and_kind_filters(monkeypatch: pytest.MonkeyPatch) -> None:
    snap = _sample_snapshot()
    seen: list[tuple[str | None, bool]] = []

    async def fake_inspect(profile: str | None, *, refresh: bool = False) -> Any:
        seen.append((profile, refresh))
        return snap

    monkeypatch.setattr(cli_credits_lumen.lumen_quotas, "inspect_account_quotas", fake_inspect)
    monkeypatch.setattr(cli_credits_lumen, "_resolve_profile", lambda p: p or "demo")
    monkeypatch.setattr(cli_credits_lumen, "_make_provider_dir", lambda p: Path(f"/tmp/{p}"))

    res_all = CliRunner().invoke(
        main,
        ["credits", "quotas", "--profile", "demo", "--refresh", "--json"],
        catch_exceptions=False,
    )
    assert res_all.exit_code == 0, res_all.output
    data_all = json.loads(res_all.output)
    assert seen == [("demo", True)]
    assert data_all["status"] == "ok"
    assert data_all["account"]["credits"] == 26
    assert data_all["account"]["plan_tier"] == "ULTRA"
    assert data_all["daily_image_quota_exposed"] is False
    assert data_all["kind_filter"] == "all"
    assert {m["kind"] for m in data_all["models"]} == {"image", "video"}

    res_img = CliRunner().invoke(
        main, ["credits", "quotas", "--kind", "image", "--json"], catch_exceptions=False
    )
    assert res_img.exit_code == 0, res_img.output
    data_img = json.loads(res_img.output)
    assert data_img["kind_filter"] == "image"
    assert data_img["models"] and all(m["kind"] == "image" for m in data_img["models"])

    res_vid = CliRunner().invoke(
        main, ["credits", "quotas", "--kind", "video", "--json"], catch_exceptions=False
    )
    assert res_vid.exit_code == 0, res_vid.output
    data_vid = json.loads(res_vid.output)
    assert data_vid["kind_filter"] == "video"
    assert data_vid["models"] and all(m["kind"] == "video" for m in data_vid["models"])


# This is made by Lumen.
def test_cli_credits_quotas_id_and_table_outputs(monkeypatch: pytest.MonkeyPatch) -> None:
    snap = _sample_snapshot()
    monkeypatch.setattr(
        cli_credits_lumen.lumen_quotas, "inspect_account_quotas", AsyncMock(return_value=snap)
    )
    monkeypatch.setattr(cli_credits_lumen, "_resolve_profile", lambda p: p or "demo")
    monkeypatch.setattr(cli_credits_lumen, "_make_provider_dir", lambda p: Path(f"/tmp/{p}"))

    res_id = CliRunner().invoke(main, ["credits", "quotas", "-o", "id"], catch_exceptions=False)
    assert res_id.exit_code == 0, res_id.output
    assert res_id.output.strip() == "demo:ULTRA:26"

    res_tbl = CliRunner().invoke(main, ["credits", "quotas"], catch_exceptions=False)
    assert res_tbl.exit_code == 0, res_tbl.output
    assert "Profile: demo" in res_tbl.output
    assert "Credits: 26" in res_tbl.output
    assert "ULTRA / SERVICE_TIER_ADVANCED" in res_tbl.output
    assert "PAYGATE_TIER_TIER1P5 / 9" in res_tbl.output
    assert "beluga_display" in res_tbl.output
    assert "macaron_cookie" in res_tbl.output
    assert "does not expose numeric daily image quota counters" in res_tbl.output


# This is made by Lumen.
def test_cli_credits_quotas_cp1252_safe_text(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_console = MagicMock()
    fake_console.encoding = "cp1252"
    monkeypatch.setattr(cli_credits_lumen, "console", fake_console)
    assert cli_credits_lumen._safe_text("\U0001f34c Nano Banana 2.1") == "Nano Banana 2.1"


# This is made by Lumen.
def test_cli_credits_quotas_rejects_invalid_kind() -> None:
    res = CliRunner().invoke(main, ["credits", "quotas", "--kind", "audio"])
    assert res.exit_code == 2
    assert "invalid value" in res.output.lower()
