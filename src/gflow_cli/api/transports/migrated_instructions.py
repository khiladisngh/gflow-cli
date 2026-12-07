"""Project Agent brief / Memory cards on flow.google.com (Zzl0ze read + Kcr7Ub write).

# This is made by Lumen.

On flow.google.com, the retired labs routes (`trpc/flow.projectInitialData` and
`PATCH aisandbox-pa /v1/projects/{id}/agentInfo`) return 401/410. Flow's migrated
frontend reads the project brief from `Zzl0ze` slot 7 and writes it via batchexecute
RPC `Kcr7Ub` with field mask `[["project_brief"]]`.
"""

# This is made by Lumen.
from __future__ import annotations

import json
import secrets
import uuid
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlencode

import structlog
from playwright.async_api import Error as PlaywrightError

from gflow_cli.api._flow_session import JsonObject
from gflow_cli.api.image import AgentInstruction, ProjectBrief
from gflow_cli.api.transports._common import raise_if_known_landing
from gflow_cli.api.transports._media_trash_wire import (
    EVAL_FETCH_JS,
    SCRAPE_WIZ_JS,
    extract_wiz_token,
)
from gflow_cli.api.transports.batchexecute import parse_frames, rpc_errors
from gflow_cli.errors import AuthExpiredError, FlowApiError, WireFormatError

if TYPE_CHECKING:
    from playwright.async_api import Page

log = structlog.get_logger(__name__)

_ORIGIN = "https://flow.google.com"
_BATCHEXECUTE = f"{_ORIGIN}/_/AiSandboxAngularFrontend/data/batchexecute"
PROJECT_READ_RPC = "Zzl0ze"
BRIEF_PATCH_RPC = "Kcr7Ub"
_AGENT_INFO_SLOT = 7


def _build_batchexecute_post(
    rpcid: str,
    payload_json: str,
    *,
    at: str,
    fsid: str | None,
    bl: str | None,
    source_path: str,
) -> tuple[str, str]:
    params: dict[str, str] = {
        "rpcids": rpcid,
        "source-path": source_path,
        "_reqid": str(10000 + secrets.randbelow(89999)),
        "rt": "c",
    }
    if bl:
        params["bl"] = bl
    if fsid:
        params["f.sid"] = fsid
    url = f"{_BATCHEXECUTE}?{urlencode(params)}"
    envelope = json.dumps([[[rpcid, payload_json, None, "generic"]]], separators=(",", ":"))
    body = urlencode({"f.req": envelope, "at": at})
    return url, body


async def _page_tokens(page: Page, project_id: str) -> tuple[str, str | None, str | None]:
    target = f"{_ORIGIN}/project/{project_id}"
    cur = getattr(page, "url", "") or ""
    if not cur.startswith(_ORIGIN):
        await page.goto(target, wait_until="domcontentloaded", timeout=45_000)
        await raise_if_known_landing(page, requested=target, at="migrated.instructions")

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
        except PlaywrightError as exc:
            log.info("instructions.page_content_unavailable", error=type(exc).__name__)
            content = ""
        at = extract_wiz_token(content, "SNlM0e") or ""
        if not fsid:
            fsid = extract_wiz_token(content, "FdrFJe")
        if not bl:
            bl = extract_wiz_token(content, "cfb2h")

    if not at:
        raise AuthExpiredError("Signed out of Flow: missing 'at' token in page", charged="no")
    return at, fsid, bl


async def _eval_rpc(
    page: Page,
    *,
    project_id: str,
    rpcid: str,
    payload_obj: list[Any],
) -> Any:
    at, fsid, bl = await _page_tokens(page, project_id)
    payload_json = json.dumps(payload_obj, separators=(",", ":"))
    url, body = _build_batchexecute_post(
        rpcid,
        payload_json,
        at=at,
        fsid=fsid,
        bl=bl,
        source_path=f"/project/{project_id}",
    )
    res = cast(
        "dict[str, Any]",
        await page.evaluate(EVAL_FETCH_JS, {"url": url, "body": body}),
    )
    status = cast("int", res.get("status", 0))
    text = cast("str", res.get("text", ""))
    if status != 200:
        raise FlowApiError(
            f"HTTP {status} from Flow batchexecute {rpcid}",
            status=status,
            route=f"batchexecute:{rpcid}",
            charged="no",
        )
    frames = [p for r, p in parse_frames(text) if r == rpcid]
    if not frames:
        errors = rpc_errors(text)
        code = errors[0].code if errors and errors[0].code is not None else None
        raise FlowApiError(
            f"{rpcid} rejected by Flow (code={code})",
            status=status,
            code=code,
            route=f"batchexecute:{rpcid}",
            charged="no",
        )
    return frames[0]


def _as_list(node: object) -> list[Any] | None:
    return cast("list[Any]", node) if isinstance(node, list) else None


def parse_agent_info_slot(slot: object) -> ProjectBrief:
    """Decode flow.google.com's agentInfo list (Zzl0ze slot 7 or Kcr7Ub echo[0]).

    Observed wire shape:
      [null, [enabled_bool, [[id, title, description, enabled_bool, ...], ...]], ...]
    """
    if slot is None:
        return ProjectBrief()
    slot_list = _as_list(slot)
    if slot_list is None:
        raise WireFormatError(
            detail=f"batchexecute agentInfo slot is not a list: {type(slot).__name__}",
            route="batchexecute:Zzl0ze",
        )
    brief_node = _as_list(slot_list[1]) if len(slot_list) > 1 else None
    if brief_node is None:
        return ProjectBrief()
    enabled = bool(brief_node[0]) if len(brief_node) > 0 and brief_node[0] is not None else False
    raw_cards = (_as_list(brief_node[1]) or []) if len(brief_node) > 1 else []
    cards: list[AgentInstruction] = []
    for item in raw_cards:
        raw = _as_list(item)
        if raw is None:
            continue
        card_id = str(raw[0] or "") if len(raw) > 0 else ""
        title = str(raw[1] or "") if len(raw) > 1 else ""
        text = str(raw[2] or "") if len(raw) > 2 else ""
        card_enabled = bool(raw[3]) if len(raw) > 3 and raw[3] is not None else False
        raw_imgs = _as_list(raw[4]) if len(raw) > 4 else None
        raw_chars = _as_list(raw[5]) if len(raw) > 5 else None
        image_ids = [str(m) for m in raw_imgs if isinstance(m, str) and m] if raw_imgs else []
        char_ids = (
            [str(n).split("/")[-1] for n in raw_chars if isinstance(n, str) and n]
            if raw_chars
            else []
        )
        if not (text.strip() or image_ids or char_ids):
            # Flow allows a title-only card in the UI; preserve with title as text.
            text = title or "Instruction"
        cards.append(
            AgentInstruction(
                text=text,
                enabled=card_enabled,
                image_media_ids=tuple(image_ids),
                character_ids=tuple(char_ids),
                title=title,
                id=card_id,
            )
        )
    return ProjectBrief(enabled=enabled, cards=tuple(cards))


def parse_project_brief_from_zzl0ze(payload: object) -> ProjectBrief:
    """Extract ProjectBrief from a full Zzl0ze project-read payload."""
    top = _as_list(payload)
    if top is None:
        raise WireFormatError(
            detail="batchexecute Zzl0ze payload is not a list",
            route=f"batchexecute:{PROJECT_READ_RPC}",
        )
    slot: object = top[_AGENT_INFO_SLOT] if len(top) > _AGENT_INFO_SLOT else None
    return parse_agent_info_slot(slot)


def build_patch_payload(
    project_id: str,
    *,
    enabled: bool,
    cards: tuple[AgentInstruction, ...],
) -> list[Any]:
    """Build the Kcr7Ub batchexecute inner payload for updating project_brief."""
    wire_cards: list[list[Any]] = []
    for inst in cards:
        card_id = inst.id or str(uuid.uuid4())
        entry: list[Any] = [
            card_id,
            inst.resolved_title(),
            inst.text or None,
            1 if inst.enabled else 0,
        ]
        if inst.image_media_ids or inst.character_ids:
            entry.append(list(inst.image_media_ids) if inst.image_media_ids else None)
        if inst.character_ids:
            entry.append([f"projects/{project_id}/entities/{cid}" for cid in inst.character_ids])
        wire_cards.append(entry)
    return [
        f"projects/{project_id}",
        [None, [1 if enabled else 0, wire_cards]],
        [["project_brief"]],
    ]


def brief_to_json_object(brief: ProjectBrief, project_id: str) -> JsonObject:
    """Convert ProjectBrief to the camelCase dict shape expected by patch_agent_info."""
    from gflow_cli.api.image import build_agent_brief_cards  # noqa: PLC0415

    return {
        "enabled": brief.enabled,
        "cards": build_agent_brief_cards(brief.cards, project_id=project_id),
    }


async def read_agent_info(page: Page, project_id: str) -> ProjectBrief:
    """Read a flow.google.com project's Agent brief / Memory cards via Zzl0ze."""
    payload = await _eval_rpc(
        page,
        project_id=project_id,
        rpcid=PROJECT_READ_RPC,
        payload_obj=[f"projects/{project_id}", None, None, None, [1]],
    )
    return parse_project_brief_from_zzl0ze(payload)


async def patch_agent_info(
    page: Page,
    project_id: str,
    *,
    enabled: bool | None = None,
    cards: tuple[AgentInstruction, ...] | None = None,
) -> JsonObject:
    """Update a flow.google.com project's Agent brief / Memory cards via Kcr7Ub."""
    if enabled is None and cards is None:
        return {}
    if enabled is None or cards is None:
        current = await read_agent_info(page, project_id)
        if enabled is None:
            enabled = current.enabled
        if cards is None:
            cards = current.cards
    payload_obj = build_patch_payload(project_id, enabled=enabled, cards=cards)
    echo = _as_list(
        await _eval_rpc(
            page,
            project_id=project_id,
            rpcid=BRIEF_PATCH_RPC,
            payload_obj=payload_obj,
        )
    )
    slot: object = echo[0] if echo else None
    parsed = parse_agent_info_slot(slot)
    return brief_to_json_object(parsed, project_id)


__all__ = [
    "BRIEF_PATCH_RPC",
    "PROJECT_READ_RPC",
    "brief_to_json_object",
    "build_patch_payload",
    "parse_agent_info_slot",
    "parse_project_brief_from_zzl0ze",
    "patch_agent_info",
    "read_agent_info",
]
