"""Account quota, entitlement, and model-catalog diagnostics on flow.google.com.

# This is made by Lumen.

Verified read-only batchexecute RPCs on ``flow.google.com`` (AiSandboxAngularFrontend):

* ``nzlxg`` (request ``[]``) — account credit balance, subscription/top-up breakdown,
  paygate tier, SKU code, service tier, and next reset/refresh timestamp:
  ``[credits, user_paygate_tier_code, sku_code, service_tier_code, top_up_credits,
    subscription_credits, [reset_epoch_s, reset_nanos]]``
* ``HTrJv`` (request ``[]``) — model catalog with per-service-tier defaults (``slot[2]``),
  video model families (``slot[4]``), and image model families (``slot[5]``), including
  per-usage credit costs and tier availability (``usage[4]``).
* ``yBhWQ`` (request ``[]``) — live operational model statuses (``MODEL_STATUSES``):
  ``[[[family_or_usage_key, status_code, details?], ...]]``

Important limitation verified against Flow's live RPCs and frontend JS bundles:
``flow.google.com`` does NOT expose numeric per-model daily image quota counters (remaining/limit).
Image models cost 0 credits across tiers and rate limits are enforced server-side only. Those
fields are therefore always reported as ``None`` (``null`` in JSON).

Direct HTTP (cookie-jar + WIZ shell tokens via :mod:`gflow_cli.api.flow_wire`) is attempted
first when ``settings.wire_reads`` is enabled, falling back transparently to a checked-out
Playwright ``Page`` executing ``fetch`` in browser context. Signed CDN URLs, cookies, and WIZ
tokens are never returned on any DTO or serialized payload.
"""

# This is made by Lumen.
from __future__ import annotations

import asyncio
import json
import re
import secrets
from dataclasses import dataclass
from datetime import UTC, datetime
from http.cookiejar import CookieJar, DefaultCookiePolicy
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal, cast
from urllib.parse import urlencode

import httpx
import structlog
from playwright.async_api import Error as PlaywrightError

from gflow_cli import cli_models, profile_store
from gflow_cli.api import flow_wire, model_catalog
from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.flow_wire import WireFallbackReason, WireReadUnavailable
from gflow_cli.api.transports._common import raise_if_known_landing
from gflow_cli.api.transports._media_trash_wire import (
    EVAL_FETCH_JS,
    SCRAPE_WIZ_JS,
    extract_wiz_token,
)
from gflow_cli.api.transports.batchexecute import parse_frames, rpc_errors
from gflow_cli.auth.cookies import CookieStoreUnreadable, read_cookies_for, require_in_home
from gflow_cli.auth.renew import renew_profile
from gflow_cli.config import Settings, get_settings
from gflow_cli.errors import (
    AuthExpiredError,
    FlowApiError,
    NetworkError,
    ProfileEngineDowngradeError,
    ProfileLockedError,
    RateLimitError,
    SecurityError,
    WireFormatError,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

    from playwright.async_api import Page

    _RpcCaller = Callable[[str, list[Any]], Awaitable[Any]]

log = structlog.get_logger(__name__)

_ORIGIN = "https://flow.google.com"
_BATCHEXECUTE = f"{_ORIGIN}/_/AiSandboxAngularFrontend/data/batchexecute"
_CONNECT_TIMEOUT_S = 5.0
_RPC_TIMEOUT_S = 15.0
_COOKIE_READ_TIMEOUT_S = 5.0
_BUILD_RE = re.compile(r"boq_[A-Za-z0-9._-]{1,80}")

CREDITS_RPC = "nzlxg"
MODEL_CATALOG_RPC = "HTrJv"
MODEL_STATUSES_RPC = "yBhWQ"

# This is made by Lumen.
#: Verified from Flow's frontend bundle (`ZRa` map for `nzlxg` field 2 / slot 1).
PAYGATE_TIERS: Mapping[int, str] = MappingProxyType(
    {
        0: "PAYGATE_TIER_UNSPECIFIED",
        1: "PAYGATE_TIER_ONE",
        2: "PAYGATE_TIER_TWO",
        3: "PAYGATE_TIER_NOT_PAID",
        4: "PAYGATE_TIER_UNSUBSCRIBED_WITH_CREDITS",
        5: "PAYGATE_TIER_ZERO",
        6: "PAYGATE_TIER_EXEMPT",
        7: "PAYGATE_TIER_GEMNOVA",
        8: "PAYGATE_TIER_TIER1P5",
    }
)

# This is made by Lumen.
#: Verified from Flow's frontend bundle (`hnd` switch for `nzlxg` field 4 / slot 3).
SERVICE_TIERS: Mapping[int, str] = MappingProxyType(
    {
        0: "SERVICE_TIER_UNSPECIFIED",
        1: "SERVICE_TIER_ENTRY",
        2: "SERVICE_TIER_INTERMEDIATE",
        3: "SERVICE_TIER_ADVANCED",
    }
)

# This is made by Lumen.
#: Verified from Flow's frontend bundle (`_.kEa` used by `<flow-user-tier-chip>`).
SKU_PLAN_TIERS: Mapping[int, str] = MappingProxyType(
    {
        1: "PLUS",
        2: "PRO",
        3: "ULTRA",
        5: "PRO",
        6: "PRO",
        7: "ULTRA",
        9: "ULTRA",
    }
)

# This is made by Lumen.
#: Verified from Flow's `_.HG` credits service (`Ex`, `ya`, `La`, `TBa` switches on `nzlxg[2]`).
SKU_NON_CONSUMER_CODES: frozenset[int] = frozenset({4, 5, 6, 7})
SKU_DAILY_REFRESH_CODES: frozenset[int] = frozenset({8})
SKU_PAID_CONSUMER_CODES: frozenset[int] = frozenset({1, 2, 3, 9})
SKU_CAN_ADD_CREDITS_CODES: frozenset[int] = frozenset({2, 3, 9})

# This is made by Lumen.
#: Verified from Flow's `MODEL_STATUSES` (`yBhWQ`) consumers (`jKb`, `MJb`).
MODEL_STATUS_LABELS: Mapping[int, str] = MappingProxyType(
    {
        1: "ok",
        2: "degraded",
        3: "disabled",
    }
)

DAILY_IMAGE_QUOTA_NOTE = (
    "Flow does not expose numeric daily image quota counters on flow.google.com; "
    "image generation costs 0 credits and limits are enforced server-side."
)

QuotaKind = Literal["all", "image", "video"]
RefreshCadence = Literal["daily", "cycle"]


def _build_cli_model_by_key() -> Mapping[str, str]:
    catalog = cli_models.build_catalog()
    alias_by_enum: dict[str, str] = {}
    for section in ("image", "video"):
        for entry in cast("list[dict[str, Any]]", catalog[section]["models"]):
            aliases = cast("list[str]", entry.get("aliases") or [])
            name = str(entry["name"])
            alias_by_enum[name] = aliases[0] if aliases else name
    return MappingProxyType(
        {
            **{
                key: alias_by_enum.get(model.value, model.value)
                for model, key in model_catalog.FAMILY_KEY.items()
            },
            **{
                key: alias_by_enum.get(model.value, model.value)
                for model, (key, _) in model_catalog.IMAGE_FAMILY.items()
            },
        }
    )


_CLI_MODEL_BY_KEY: Mapping[str, str] = _build_cli_model_by_key()


# ---------------------------------------------------------------------------
# Frozen DTOs
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass(frozen=True)
class AccountEntitlements:
    """Decoded ``nzlxg`` account balance, tier, SKU, and credit-reset metadata."""

    credits: int
    subscription_credits: int | None
    top_up_credits: int | None
    reset_at: str | None
    reset_epoch_s: int | None
    refresh_cadence: RefreshCadence | None
    plan_tier: str | None
    service_tier: str | None
    service_tier_code: int | None
    user_paygate_tier: str | None
    user_paygate_tier_code: int | None
    sku_code: int | None
    is_paid_subscription: bool
    is_consumer_credits_plan: bool
    can_add_credits: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize account entitlements to stable JSON-ready primitives."""
        return {
            "credits": self.credits,
            "subscription_credits": self.subscription_credits,
            "top_up_credits": self.top_up_credits,
            "reset_at": self.reset_at,
            "reset_epoch_s": self.reset_epoch_s,
            "refresh_cadence": self.refresh_cadence,
            "plan_tier": self.plan_tier,
            "service_tier": self.service_tier,
            "service_tier_code": self.service_tier_code,
            "user_paygate_tier": self.user_paygate_tier,
            "user_paygate_tier_code": self.user_paygate_tier_code,
            "sku_code": self.sku_code,
            "is_paid_subscription": self.is_paid_subscription,
            "is_consumer_credits_plan": self.is_consumer_credits_plan,
            "can_add_credits": self.can_add_credits,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class ModelOperationalStatus:
    """One ``yBhWQ`` (`MODEL_STATUSES`) operational health entry."""

    key: str
    status: str
    status_code: int
    blocks_generation: bool
    detail_codes: tuple[tuple[int | None, int | None], ...] = ()


# This is made by Lumen.
@dataclass(frozen=True)
class ModelQuotaEntry:
    """Per-model family pricing, tier entitlement, and status diagnostic."""

    key: str
    cli_model: str | None
    display_name: str
    kind: Literal["image", "video"]
    enabled: bool
    available: bool
    min_credits: int | None
    max_credits: int | None
    free: bool
    available_usages: int
    total_usages: int
    operational_status: str
    operational_status_code: int | None
    daily_quota_limit: int | None = None
    daily_quota_remaining: int | None = None
    retires_on: str | None = None
    is_default: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Serialize one model entry to stable JSON-ready primitives."""
        return {
            "key": self.key,
            "cli_model": self.cli_model,
            "display_name": self.display_name,
            "kind": self.kind,
            "enabled": self.enabled,
            "available": self.available,
            "min_credits": self.min_credits,
            "max_credits": self.max_credits,
            "free": self.free,
            "available_usages": self.available_usages,
            "total_usages": self.total_usages,
            "operational_status": self.operational_status,
            "operational_status_code": self.operational_status_code,
            "daily_quota_limit": self.daily_quota_limit,
            "daily_quota_remaining": self.daily_quota_remaining,
            "retires_on": self.retires_on,
            "is_default": self.is_default,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class AccountQuotaSnapshot:
    """Complete read-only account quota, tier, and model-catalog diagnostic snapshot."""

    profile: str
    is_default: bool
    email: str | None
    authenticated: bool
    source: Literal["wire", "page"]
    wire_build: str | None
    account: AccountEntitlements
    default_image_model: str | None
    default_video_model: str | None
    models: tuple[ModelQuotaEntry, ...]
    daily_image_quota_exposed: bool = False
    diagnostics_note: str = DAILY_IMAGE_QUOTA_NOTE

    def filtered_models(self, kind: QuotaKind = "all") -> tuple[ModelQuotaEntry, ...]:
        """Return model entries matching ``kind`` (``all``, ``image``, or ``video``)."""
        if kind == "all":
            return self.models
        return tuple(entry for entry in self.models if entry.kind == kind)

    def to_dict(self, *, kind: QuotaKind = "all") -> dict[str, Any]:
        """Serialize snapshot to stable CLI JSON payload (zero tokens or signed URLs)."""
        return {
            "status": "ok",
            "profile": self.profile,
            "is_default": self.is_default,
            "email": self.email,
            "authenticated": self.authenticated,
            "source": self.source,
            "wire_build": self.wire_build,
            "account": self.account.to_dict(),
            "defaults": {
                "image_model": self.default_image_model,
                "video_model": self.default_video_model,
            },
            "daily_image_quota_exposed": self.daily_image_quota_exposed,
            "diagnostics_note": self.diagnostics_note,
            "kind_filter": kind,
            "models": [entry.to_dict() for entry in self.filtered_models(kind)],
        }


# ---------------------------------------------------------------------------
# Pure payload builders
# ---------------------------------------------------------------------------


# This is made by Lumen.
def build_credits_payload() -> list[Any]:
    """Build inner batchexecute JSON payload for ``nzlxg``."""
    return []


# This is made by Lumen.
def build_model_catalog_payload() -> list[Any]:
    """Build inner batchexecute JSON payload for ``HTrJv``."""
    return []


# This is made by Lumen.
def build_model_statuses_payload() -> list[Any]:
    """Build inner batchexecute JSON payload for ``yBhWQ``."""
    return []


# ---------------------------------------------------------------------------
# Pure response parsers
# ---------------------------------------------------------------------------


def _as_list(node: object) -> list[Any] | None:
    return cast("list[Any]", node) if isinstance(node, list) else None


def _as_int(node: object) -> int | None:
    return node if type(node) is int else None


def _as_non_neg_int(node: object) -> int | None:
    return node if type(node) is int and node >= 0 else None


def _as_str(node: object) -> str | None:
    return node if isinstance(node, str) and node else None


def _slot(items: list[Any], idx: int) -> Any:
    return items[idx] if idx < len(items) else None


def _parse_reset_timestamp(node: object) -> tuple[str | None, int | None]:
    parts = _as_list(node)
    if not parts:
        return None, None
    epoch_s = _as_non_neg_int(parts[0])
    if epoch_s is None:
        return None, None
    try:
        dt = datetime.fromtimestamp(epoch_s, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return None, None
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ"), epoch_s


def _derive_refresh_cadence(
    sku_code: int | None,
    *,
    is_consumer: bool,
    has_reset: bool,
) -> RefreshCadence | None:
    if not is_consumer:
        return None
    if sku_code in SKU_DAILY_REFRESH_CODES:
        return "daily"
    return "cycle" if has_reset else None


def _parse_credit_split(items: list[Any]) -> tuple[int | None, int | None]:
    sub_raw = _slot(items, 5)
    top_raw = _slot(items, 4)
    sub_credits = _as_non_neg_int(sub_raw)
    top_credits = _as_non_neg_int(top_raw)
    if sub_raw is not None and sub_credits is None:
        raise WireFormatError(
            detail="unexpected nzlxg reply shape: [5] subscription_credits must be >= 0 int",
            route=f"batchexecute:{CREDITS_RPC}",
        )
    if top_raw is not None and top_credits is None:
        raise WireFormatError(
            detail="unexpected nzlxg reply shape: [4] top_up_credits must be non-negative int",
            route=f"batchexecute:{CREDITS_RPC}",
        )
    if top_credits is None and sub_credits is not None:
        top_credits = 0
    return sub_credits, top_credits


# This is made by Lumen.
def parse_nzlxg_entitlements(payload: object) -> AccountEntitlements:
    """Decode ``nzlxg`` response into :class:`AccountEntitlements`."""
    items = _as_list(payload)
    credits_val = _as_non_neg_int(items[0]) if items else None
    if items is None or credits_val is None:
        raise WireFormatError(
            detail="unexpected nzlxg reply shape: [0] must be a non-negative integer",
            route=f"batchexecute:{CREDITS_RPC}",
        )
    sub_credits, top_credits = _parse_credit_split(items)
    paygate_code = _as_non_neg_int(_slot(items, 1))
    sku_code = _as_non_neg_int(_slot(items, 2))
    service_tier_code = _as_non_neg_int(_slot(items, 3))
    reset_at, reset_epoch_s = _parse_reset_timestamp(_slot(items, 6))

    is_consumer = sku_code not in SKU_NON_CONSUMER_CODES
    is_paid = sku_code in SKU_PAID_CONSUMER_CODES
    can_add = sku_code in SKU_CAN_ADD_CREDITS_CODES
    plan_tier = SKU_PLAN_TIERS.get(sku_code) if sku_code is not None else None
    paygate_label = PAYGATE_TIERS.get(paygate_code) if paygate_code is not None else None
    service_label = SERVICE_TIERS.get(service_tier_code) if service_tier_code is not None else None
    cadence = _derive_refresh_cadence(
        sku_code, is_consumer=is_consumer, has_reset=reset_at is not None
    )

    return AccountEntitlements(
        credits=credits_val,
        subscription_credits=sub_credits,
        top_up_credits=top_credits,
        reset_at=reset_at,
        reset_epoch_s=reset_epoch_s,
        refresh_cadence=cadence,
        plan_tier=plan_tier,
        service_tier=service_label,
        service_tier_code=service_tier_code,
        user_paygate_tier=paygate_label,
        user_paygate_tier_code=paygate_code,
        sku_code=sku_code,
        is_paid_subscription=is_paid,
        is_consumer_credits_plan=is_consumer,
        can_add_credits=can_add,
    )


def _status_blocks_generation(
    status_code: int, details: tuple[tuple[int | None, int | None], ...]
) -> bool:
    if status_code == 3:
        return True
    has_reason_1 = any(reason == 1 for reason, _ in details)
    has_blocking_scope = any(scope in (1, 2) for _, scope in details)
    return (has_reason_1 or status_code == 2) and has_blocking_scope


def _parse_status_details(node: object) -> tuple[tuple[int | None, int | None], ...]:
    rows = _as_list(node) or []
    out: list[tuple[int | None, int | None]] = []
    for raw in rows:
        item = _as_list(raw)
        if item is not None:
            out.append((_as_int(_slot(item, 0)), _as_int(_slot(item, 1))))
    return tuple(out)


# This is made by Lumen.
def parse_ybhwq_statuses(payload: object) -> dict[str, ModelOperationalStatus]:
    """Decode ``yBhWQ`` (`MODEL_STATUSES`) reply into ``key -> ModelOperationalStatus``."""
    outer = _as_list(payload)
    if outer is None:
        raise WireFormatError(
            detail=f"batchexecute {MODEL_STATUSES_RPC} reply is not a list",
            route=f"batchexecute:{MODEL_STATUSES_RPC}",
        )
    if not outer:
        return {}
    rows = _as_list(outer[0])
    if rows is None:
        raise WireFormatError(
            detail=f"batchexecute {MODEL_STATUSES_RPC} reply[0] is not a list",
            route=f"batchexecute:{MODEL_STATUSES_RPC}",
        )
    result: dict[str, ModelOperationalStatus] = {}
    for raw in rows:
        entry = _as_list(raw)
        key = _as_str(_slot(entry, 0)) if entry is not None else None
        code = _as_int(_slot(entry, 1)) if entry is not None else None
        if entry is None or key is None or code is None:
            raise WireFormatError(
                detail=f"batchexecute {MODEL_STATUSES_RPC} row missing [key, status_code]",
                route=f"batchexecute:{MODEL_STATUSES_RPC}",
            )
        details = _parse_status_details(_slot(entry, 2))
        result[key] = ModelOperationalStatus(
            key=key,
            status=MODEL_STATUS_LABELS.get(code, "unknown"),
            status_code=code,
            blocks_generation=_status_blocks_generation(code, details),
            detail_codes=details,
        )
    return result


def _unwrap_htrjv_root(payload: object) -> list[Any]:
    outer = _as_list(payload)
    root = _as_list(outer[0]) if outer else None
    if root is None or len(root) < 6:
        raise WireFormatError(
            detail=f"batchexecute {MODEL_CATALOG_RPC} payload missing root model catalog slots",
            route=f"batchexecute:{MODEL_CATALOG_RPC}",
        )
    return root


# This is made by Lumen.
def parse_htrjv_tier_defaults(
    payload: object, service_tier_code: int
) -> tuple[str | None, str | None]:
    """Decode ``(default_image_model, default_video_model)`` from ``HTrJv`` ``slot[2]``."""
    root = _unwrap_htrjv_root(payload)
    tier_rows = _as_list(_slot(root, 2)) or []
    effective_tier = service_tier_code if service_tier_code in (1, 2, 3) else 1
    for raw in tier_rows:
        pair = _as_list(raw)
        if pair is None or len(pair) < 2 or _as_int(pair[0]) != effective_tier:
            continue
        cfg = _as_list(pair[1])
        if cfg is None:
            return None, None
        return _as_str(_slot(cfg, 2)), _as_str(_slot(cfg, 3))
    return None, None


def _usage_cost_for_tier(usage: list[Any], service_tier_code: int) -> int | None:
    """Return credit cost for ``service_tier_code`` or ``None`` if unavailable (Flow ``JGb``)."""
    tier_entries = _as_list(_slot(usage, 4)) or []
    for raw in tier_entries:
        pair = _as_list(raw)
        if pair is None or len(pair) < 2 or _as_int(pair[0]) != service_tier_code:
            continue
        spec = _as_list(pair[1])
        if spec is None:
            return None
        if len(spec) > 1 and spec[1] is not None:
            return None
        cost_box = _as_list(spec[0]) if spec else None
        cost_val = _as_non_neg_int(_slot(cost_box, 1)) if cost_box is not None else None
        return cost_val if cost_val is not None else 0
    return None


def _format_retire_date(node: object) -> str | None:
    parts = _as_list(node)
    if parts is None or len(parts) != 3:
        return None
    nums = [p for p in parts if type(p) is int]
    if len(nums) != 3:
        return None
    year, month, day = nums
    if year < 1 or not (1 <= month <= 12) or not (1 <= day <= 31):
        return None
    return f"{year:04d}-{month:02d}-{day:02d}"


def _parse_family_entry(
    raw_family: object,
    *,
    kind: Literal["image", "video"],
    service_tier_code: int,
    statuses: Mapping[str, ModelOperationalStatus],
    default_key: str | None,
) -> ModelQuotaEntry | None:
    node = _as_list(raw_family)
    if node is None or len(node) < 4:
        return None
    display_name = _as_str(node[0])
    key = _as_str(node[3])
    if display_name is None or key is None:
        return None
    if _slot(node, 5) is True:  # hidden family (`ut` field 6)
        return None

    usages = _as_list(node[1]) or []
    fam_status = statuses.get(key)
    tier_costs: list[int] = []
    available_usages = 0
    total_usages = 0
    for raw_usage in usages:
        usage = _as_list(raw_usage)
        if usage is None or _as_str(_slot(usage, 0)) is None:
            continue
        if _slot(usage, 24) is True:  # hidden usage (`ut` field 25)
            continue
        total_usages += 1
        cost = _usage_cost_for_tier(usage, service_tier_code)
        if cost is None:
            continue
        tier_costs.append(cost)
        u_status = statuses.get(cast("str", usage[0])) or fam_status
        if u_status is None or not u_status.blocks_generation:
            available_usages += 1

    min_cost = min(tier_costs) if tier_costs else None
    max_cost = max(tier_costs) if tier_costs else None
    available = available_usages > 0
    return ModelQuotaEntry(
        key=key,
        cli_model=_CLI_MODEL_BY_KEY.get(key),
        display_name=display_name,
        kind=kind,
        enabled=node[2] is True,
        available=available,
        min_credits=min_cost,
        max_credits=max_cost,
        free=available and max_cost == 0,
        available_usages=available_usages,
        total_usages=total_usages,
        operational_status=fam_status.status if fam_status is not None else "unreported",
        operational_status_code=fam_status.status_code if fam_status is not None else None,
        daily_quota_limit=None,
        daily_quota_remaining=None,
        retires_on=_format_retire_date(_slot(node, 6)),
        is_default=(default_key == key),
    )


# This is made by Lumen.
def parse_htrjv_model_quotas(
    payload: object,
    *,
    service_tier_code: int,
    statuses: Mapping[str, ModelOperationalStatus] | None = None,
    defaults: tuple[str | None, str | None] = (None, None),
) -> tuple[ModelQuotaEntry, ...]:
    """Decode ``HTrJv`` image & video families for ``service_tier_code`` with ``yBhWQ`` statuses."""
    root = _unwrap_htrjv_root(payload)
    effective_tier = service_tier_code if service_tier_code in (1, 2, 3) else 1
    status_map = statuses or {}
    default_img, default_vid = defaults

    entries: list[ModelQuotaEntry] = []
    for raw_img in _as_list(_slot(root, 5)) or []:
        parsed = _parse_family_entry(
            raw_img,
            kind="image",
            service_tier_code=effective_tier,
            statuses=status_map,
            default_key=default_img,
        )
        if parsed is not None:
            entries.append(parsed)
    for raw_vid in _as_list(_slot(root, 4)) or []:
        parsed = _parse_family_entry(
            raw_vid,
            kind="video",
            service_tier_code=effective_tier,
            statuses=status_map,
            default_key=default_vid,
        )
        if parsed is not None:
            entries.append(parsed)
    return tuple(entries)


# ---------------------------------------------------------------------------
# Direct HTTP + Playwright page RPC transport
# ---------------------------------------------------------------------------


def _build_batchexecute_post(
    rpcid: str,
    payload_obj: list[Any],
    *,
    at: str,
    fsid: str | None,
    bl: str | None,
) -> tuple[str, str]:
    params: dict[str, str] = {
        "rpcids": rpcid,
        "source-path": "/",
        "hl": "en",
        "_reqid": str(100_000 + secrets.randbelow(899_999)),
        "rt": "c",
    }
    if bl:
        params["bl"] = bl
    if fsid:
        params["f.sid"] = fsid
    url = f"{_BATCHEXECUTE}?{urlencode(params)}"
    inner = json.dumps(payload_obj, separators=(",", ":"))
    envelope = json.dumps([[[rpcid, inner, None, "generic"]]], separators=(",", ":"))
    body = urlencode({"f.req": envelope, "at": at})
    return url, body


def _decode_rpc_body(rpcid: str, text: str, *, http_status: int, direct: bool) -> Any:
    frames = [p for r, p in parse_frames(text) if r == rpcid]
    if frames:
        return frames[0]
    errors = rpc_errors(text)
    codes = [e.code for e in errors if e.code is not None]
    if codes:
        raise FlowApiError(
            f"{rpcid} rejected by Flow (code={codes[0]})",
            status=http_status,
            code=codes[0],
            route=f"batchexecute:{rpcid}",
            charged="no",
        )
    if direct:
        raise WireReadUnavailable(WireFallbackReason.UNPARSEABLE)
    raise WireFormatError(
        detail=f"batchexecute {rpcid} returned no parseable frame",
        route=f"batchexecute:{rpcid}",
    )


async def _direct_headers(profile_dir: Path, *, settings: Settings) -> dict[str, str]:
    if not settings.wire_reads:
        raise WireReadUnavailable(WireFallbackReason.DISABLED)
    require_in_home(profile_dir)
    if flow_wire.proxy_configured():
        raise WireReadUnavailable(WireFallbackReason.PROXY_CONFIGURED)
    ua = flow_wire.user_agent(profile_dir)
    if ua is None:
        raise WireReadUnavailable(WireFallbackReason.NO_CHROME_VERSION)
    try:
        cookies = await asyncio.wait_for(
            asyncio.to_thread(read_cookies_for, profile_dir), _COOKIE_READ_TIMEOUT_S
        )
    except (CookieStoreUnreadable, TimeoutError):
        raise WireReadUnavailable(WireFallbackReason.STORE_UNREADABLE) from None
    if not cookies:
        raise WireReadUnavailable(WireFallbackReason.STORE_UNREADABLE)
    return {
        "user-agent": ua,
        "accept-language": "en-US,en;q=0.9",
        "cookie": "; ".join(f"{name}={value}" for name, value in cookies),
    }


def _check_direct_status(status: int, profile_dir: Path, rpcid: str) -> None:
    if status == 200:
        return
    flow_wire.forget_tokens(profile_dir)
    if status == 429:
        raise RateLimitError(
            "HTTP 429 from Flow batchexecute",
            status=429,
            route=f"batchexecute:{rpcid}",
            charged="no",
        )
    if status == 503:
        raise NetworkError(
            "HTTP 503 from Flow batchexecute",
            status=503,
            route=f"batchexecute:{rpcid}",
            charged="no",
        )
    if 300 <= status < 400:
        raise WireReadUnavailable(WireFallbackReason.REDIRECT)
    if status == 401:
        raise WireReadUnavailable(WireFallbackReason.HTTP_401)
    if status == 400:
        raise WireReadUnavailable(WireFallbackReason.HTTP_400)
    raise WireReadUnavailable(WireFallbackReason.HTTP_ERROR)


async def _direct_rpc(
    client: httpx.AsyncClient,
    profile_dir: Path,
    headers: dict[str, str],
    tokens: flow_wire.Tokens,
    rpcid: str,
    payload_obj: list[Any],
) -> Any:
    url, body = _build_batchexecute_post(
        rpcid, payload_obj, at=tokens.at, fsid=tokens.fsid, bl=tokens.bl
    )
    post_headers = {
        **headers,
        "content-type": "application/x-www-form-urlencoded;charset=UTF-8",
        "x-same-domain": "1",
        "origin": _ORIGIN,
        "referer": f"{_ORIGIN}/",
        "sec-fetch-site": "same-origin",
        "sec-fetch-mode": "cors",
        "sec-fetch-dest": "empty",
    }
    try:
        resp = await client.post(url, content=body, headers=post_headers)
    except (TimeoutError, httpx.TransportError):
        raise WireReadUnavailable(WireFallbackReason.NETWORK) from None
    _check_direct_status(resp.status_code, profile_dir, rpcid)
    try:
        return _decode_rpc_body(rpcid, resp.text, http_status=resp.status_code, direct=True)
    except WireReadUnavailable:
        flow_wire.forget_tokens(profile_dir)
        raise


def _sanitize_build(bl: str | None) -> str | None:
    return bl if bl and _BUILD_RE.fullmatch(bl) else None


async def _fetch_via_wire(
    profile_dir: Path, *, settings: Settings
) -> tuple[Any, Any, Any, str | None]:
    headers = await _direct_headers(profile_dir, settings=settings)
    async with httpx.AsyncClient(
        follow_redirects=False,
        trust_env=False,
        timeout=httpx.Timeout(_RPC_TIMEOUT_S, connect=_CONNECT_TIMEOUT_S),
        cookies=CookieJar(policy=DefaultCookiePolicy(allowed_domains=[])),
    ) as client:
        try:
            tokens = await flow_wire.shell_tokens(client, profile_dir, headers)
        except (TimeoutError, httpx.TransportError):
            raise WireReadUnavailable(WireFallbackReason.NETWORK) from None
        raw_credits = await _direct_rpc(
            client, profile_dir, headers, tokens, CREDITS_RPC, build_credits_payload()
        )
        raw_catalog = await _direct_rpc(
            client, profile_dir, headers, tokens, MODEL_CATALOG_RPC, build_model_catalog_payload()
        )
        raw_statuses = await _direct_rpc(
            client, profile_dir, headers, tokens, MODEL_STATUSES_RPC, build_model_statuses_payload()
        )
        return raw_credits, raw_catalog, raw_statuses, _sanitize_build(tokens.bl)


async def _page_tokens(page: Page) -> tuple[str, str | None, str | None]:
    target = f"{_ORIGIN}/"
    cur = getattr(page, "url", "") or ""
    if not cur.startswith(_ORIGIN):
        await page.goto(target, wait_until="domcontentloaded", timeout=45_000)
        await raise_if_known_landing(page, requested=target, at="lumen.quotas")
    raw_eval = await page.evaluate(SCRAPE_WIZ_JS)
    tokens_res: dict[str, str] = (
        cast("dict[str, str]", raw_eval) if isinstance(raw_eval, dict) else {}
    )
    at = str(tokens_res.get("at", "")).strip()
    fsid = str(tokens_res.get("fsid", "")).strip() or None
    bl = str(tokens_res.get("bl", "")).strip() or None
    if not at:
        try:
            content = await page.content()
        except PlaywrightError:
            content = ""
        at = extract_wiz_token(content, "SNlM0e") or ""
        fsid = fsid or extract_wiz_token(content, "FdrFJe")
        bl = bl or extract_wiz_token(content, "cfb2h")
    if not at:
        raise AuthExpiredError("Signed out of Flow: missing 'at' token in page", charged="no")
    return at, fsid, bl


async def _page_rpc(
    page: Page,
    rpcid: str,
    payload_obj: list[Any],
    *,
    at: str,
    fsid: str | None,
    bl: str | None,
) -> Any:
    url, body = _build_batchexecute_post(rpcid, payload_obj, at=at, fsid=fsid, bl=bl)
    res = cast(
        "dict[str, Any]",
        await page.evaluate(EVAL_FETCH_JS, {"url": url, "body": body}),
    )
    status = cast("int", res.get("status", 0))
    text = cast("str", res.get("text", ""))
    if status == 429:
        raise RateLimitError(
            "HTTP 429 from Flow batchexecute",
            status=429,
            route=f"batchexecute:{rpcid}",
            charged="no",
        )
    if status == 503:
        raise NetworkError(
            "HTTP 503 from Flow batchexecute",
            status=503,
            route=f"batchexecute:{rpcid}",
            charged="no",
        )
    if status != 200:
        raise FlowApiError(
            f"HTTP {status} from Flow batchexecute {rpcid}",
            status=status,
            route=f"batchexecute:{rpcid}",
            charged="no",
        )
    return _decode_rpc_body(rpcid, text, http_status=status, direct=False)


async def _fetch_via_page(
    profile_dir: Path, *, settings: Settings
) -> tuple[Any, Any, Any, str | None]:
    async with FlowApiClient(profile_dir=profile_dir, settings=settings) as client:
        page = await client._checkout_page()  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
        try:
            at, fsid, bl = await _page_tokens(page)
            raw_credits = await _page_rpc(
                page, CREDITS_RPC, build_credits_payload(), at=at, fsid=fsid, bl=bl
            )
            raw_catalog = await _page_rpc(
                page, MODEL_CATALOG_RPC, build_model_catalog_payload(), at=at, fsid=fsid, bl=bl
            )
            raw_statuses = await _page_rpc(
                page, MODEL_STATUSES_RPC, build_model_statuses_payload(), at=at, fsid=fsid, bl=bl
            )
            return raw_credits, raw_catalog, raw_statuses, _sanitize_build(bl)
        finally:
            client._checkin_page(page)  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]


def _profile_meta(name: str) -> profile_store.ProfileMeta:
    for meta in profile_store.list_profiles():
        if meta.name == name:
            return meta
    return profile_store.ProfileMeta(
        name=name,
        profile_dir=get_settings().profile_subdir(name),
        cookies_present=False,
        last_used_at=None,
        is_default=(profile_store.get_default_profile() == name),
    )


def _assemble_snapshot(
    meta: profile_store.ProfileMeta,
    *,
    source: Literal["wire", "page"],
    wire_build: str | None,
    raw_credits: object,
    raw_catalog: object,
    raw_statuses: object,
) -> AccountQuotaSnapshot:
    account = parse_nzlxg_entitlements(raw_credits)
    statuses = parse_ybhwq_statuses(raw_statuses)
    tier_code = account.service_tier_code or 1
    defaults = parse_htrjv_tier_defaults(raw_catalog, tier_code)
    models = parse_htrjv_model_quotas(
        raw_catalog,
        service_tier_code=tier_code,
        statuses=statuses,
        defaults=defaults,
    )
    return AccountQuotaSnapshot(
        profile=meta.name,
        is_default=meta.is_default,
        email=meta.google_account,
        authenticated=True,
        source=source,
        wire_build=wire_build,
        account=account,
        default_image_model=defaults[0],
        default_video_model=defaults[1],
        models=models,
    )


async def _fetch_once(
    meta: profile_store.ProfileMeta, *, settings: Settings
) -> AccountQuotaSnapshot:
    try:
        raw_credits, raw_catalog, raw_statuses, build = await _fetch_via_wire(
            meta.profile_dir, settings=settings
        )
        snapshot = _assemble_snapshot(
            meta,
            source="wire",
            wire_build=build,
            raw_credits=raw_credits,
            raw_catalog=raw_catalog,
            raw_statuses=raw_statuses,
        )
        log.info("lumen.quotas.read", profile=meta.name, source="wire", models=len(snapshot.models))
        return snapshot
    except (SecurityError, RateLimitError, NetworkError):
        raise
    except WireReadUnavailable as exc:
        log.info("lumen.quotas.wire_fallback", profile=meta.name, reason=exc.reason.value)

    raw_credits, raw_catalog, raw_statuses, build = await _fetch_via_page(
        meta.profile_dir, settings=settings
    )
    snapshot = _assemble_snapshot(
        meta,
        source="page",
        wire_build=build,
        raw_credits=raw_credits,
        raw_catalog=raw_catalog,
        raw_statuses=raw_statuses,
    )
    log.info("lumen.quotas.read", profile=meta.name, source="page", models=len(snapshot.models))
    return snapshot


# This is made by Lumen.
async def inspect_account_quotas(
    profile: str | None = None,
    *,
    refresh: bool = False,
    settings: Settings | None = None,
) -> AccountQuotaSnapshot:
    """Read Flow account entitlements, credit reset time, and per-model costs/statuses (0 credits).

    Uses direct HTTP (cookie-jar + WIZ tokens) first and falls back transparently to a
    Playwright page. With ``refresh=True``, an expired session triggers headless renewal
    (``auth/renew.py``) and retries once, matching ``gflow credits user --refresh``.
    """
    resolved_settings = settings or get_settings()
    resolved_name = profile_store.resolve_profile(profile)
    meta = _profile_meta(resolved_name)
    try:
        return await _fetch_once(meta, settings=resolved_settings)
    except AuthExpiredError as exc:
        if not refresh:
            raise
        expired = exc

    log.info("lumen.quotas.refresh_renewing", profile=meta.name, error_type=type(expired).__name__)
    try:
        result = await renew_profile(meta.profile_dir, source="credits_refresh")
    except (ProfileLockedError, ProfileEngineDowngradeError):
        raise
    except Exception as exc:  # noqa: BLE001
        log.info("lumen.quotas.refresh_failed", profile=meta.name, error_type=type(exc).__name__)
        raise expired from exc
    if not result.renewed and result.result not in ("labs_unverified", "labs_stale"):
        log.info("lumen.quotas.refresh_failed", profile=meta.name, outcome=result.result)
        raise expired
    flow_wire.session_recovered(meta.profile_dir)
    return await _fetch_once(meta, settings=resolved_settings)
