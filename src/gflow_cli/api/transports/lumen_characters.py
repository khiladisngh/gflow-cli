"""Remote Character update CRUD on flow.google.com (Zzl0ze, wDg3C, rzMKMb, LXpojc, Sc7aEb).

# This is made by Lumen.

Verified wire RPCs on ``flow.google.com`` (AiSandboxAngularFrontend batchexecute):

* ``Zzl0ze`` — full project contents (``slot[1]`` workflows, ``slot[2]`` media,
  ``slot[5]`` characters)
  Request:  ``["projects/<project_id>", null, null, null, [1]]``
* ``wDg3C`` — direct entity lookup by entity id (no ``Zzl0ze`` eventual-consistency lag)
  Request:  ``[null, ["<entity_id>"]]``
  Response: ``[[[[project_id, entity_id, null, [1, display_name, [images, voices?, notes?]],
  ...]]]]``
* ``rzMKMb`` — single or multi-field character metadata patch
  Request:  ``[[project_id, entity_id, null, [null, display_name?, char_info?]], [field_masks]]``
  Field masks:
    - ``entity_info.display_name``
    - ``entity_info.character_info.audio_references``
    - ``entity_info.character_info.personality_notes``
  Response: ``[[project_id, entity_id, null, [1, display_name, [images, voices?, notes?]], ...]]``
* ``LXpojc`` — delete character image slot (``0`` = portrait/face, ``1`` = body; idempotent)
  Request:  ``[null, project_id, entity_id, slot_index]``
  Response: ``[[project_id, entity_id, null, [1, display_name, [images, voices?, notes?]], ...]]``
* ``Sc7aEb`` — bind existing project media UUID to an empty character slot (no reCAPTCHA)
  Request:  ``[media_id, null, null, project_id, null, null, null,
               [null, null, [entity_id, [slot_index]]], null, req_id_1, req_id_2]``
  Response: ``[media_row, workflow_row]`` (``workflow_row[5] == entity_id``)
  Note: Flow rejects ``Sc7aEb`` with gRPC code ``3`` if the target slot is currently occupied,
  so callers must clear an occupied slot via ``LXpojc`` before binding a replacement image.

Direct HTTP (cookie-jar + WIZ shell tokens via :mod:`gflow_cli.api.flow_wire`) is attempted
first when ``settings.wire_reads`` is enabled, falling back transparently to a checked-out
Playwright ``Page`` executing ``fetch`` in browser context. Signed CDN URLs are never stored
or returned on :class:`~gflow_cli.api.character.Character`.
"""

# This is made by Lumen.
from __future__ import annotations

import asyncio
import json
import secrets
import uuid
from dataclasses import dataclass
from http.cookiejar import CookieJar, DefaultCookiePolicy
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar, cast
from urllib.parse import urlencode

import httpx
import structlog
from playwright.async_api import Error as PlaywrightError

from gflow_cli.api import flow_wire
from gflow_cli.api._flow_workspace import validate_image_file
from gflow_cli.api.character import Character, voice_from_wire
from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.flow_wire import WireFallbackReason, WireReadUnavailable
from gflow_cli.api.transports._common import raise_if_known_landing
from gflow_cli.api.transports._media_trash_wire import (
    EVAL_FETCH_JS,
    SCRAPE_WIZ_JS,
    extract_wiz_token,
)
from gflow_cli.api.transports.batchexecute import parse_frames, rpc_errors
from gflow_cli.api.video import is_media_uuid
from gflow_cli.auth.cookies import CookieStoreUnreadable, read_cookies_for, require_in_home
from gflow_cli.config import Settings, get_settings
from gflow_cli.errors import (
    AuthExpiredError,
    ConfigurationError,
    FlowApiError,
    NetworkError,
    RateLimitError,
    WireFormatError,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from playwright.async_api import Page

    _RpcCaller = Callable[[str, list[Any], str, str | None], Awaitable[Any]]

log = structlog.get_logger(__name__)

_ORIGIN = "https://flow.google.com"
_BATCHEXECUTE = f"{_ORIGIN}/_/AiSandboxAngularFrontend/data/batchexecute"
_CONNECT_TIMEOUT_S = 5.0
_RPC_TIMEOUT_S = 30.0
_COOKIE_READ_TIMEOUT_S = 5.0
_GRPC_NOT_FOUND = 5

PROJECT_READ_RPC = "Zzl0ze"
GET_ENTITY_RPC = "wDg3C"
GET_MEDIA_RPC = "as29s"
PATCH_CHARACTER_RPC = "rzMKMb"
DELETE_IMAGE_SLOT_RPC = "LXpojc"
BIND_IMAGE_SLOT_RPC = "Sc7aEb"

MASK_DISPLAY_NAME = "entity_info.display_name"
MASK_AUDIO_REFERENCES = "entity_info.character_info.audio_references"
MASK_PERSONALITY_NOTES = "entity_info.character_info.personality_notes"

SLOT_PORTRAIT = 0
SLOT_BODY = 1

_SLOT_WORKFLOWS = 1
_SLOT_MEDIA = 2
_SLOT_CHARACTERS = 5


# ---------------------------------------------------------------------------
# Request DTO
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass(frozen=True)
class CharacterEditRequest:
    """Validated set of mutations to apply to one Flow Character entity."""

    new_name: str | None = None
    voice: str | None = None
    clear_voice: bool = False
    personality: str | None = None
    clear_personality: bool = False
    image_ref: str | None = None
    body_image_ref: str | None = None
    clear_body: bool = False

    def has_metadata_changes(self) -> bool:
        """Whether any ``rzMKMb`` metadata field is being updated or cleared."""
        return (
            self.new_name is not None
            or self.voice is not None
            or self.clear_voice
            or self.personality is not None
            or self.clear_personality
        )

    def has_image_changes(self) -> bool:
        """Whether any portrait or body image slot is being updated or cleared."""
        return self.image_ref is not None or self.body_image_ref is not None or self.clear_body

    def has_any_changes(self) -> bool:
        """Whether at least one mutation was requested."""
        return self.has_metadata_changes() or self.has_image_changes()


# This is made by Lumen.
@dataclass(frozen=True)
class _ResolvedTarget:
    character: Character
    slot0_occupied: bool
    slot1_occupied: bool
    face_uuid_media_id: str | None = None
    body_uuid_media_id: str | None = None


# ---------------------------------------------------------------------------
# Pure payload builders
# ---------------------------------------------------------------------------


def _normalize_lf(text: str) -> str:
    return text.replace("\r\n", "\n").replace("\r", "\n")


# This is made by Lumen.
def build_project_read_payload(project_id: str) -> list[Any]:
    """Build inner batchexecute JSON payload for ``Zzl0ze`` project contents read."""
    return [f"projects/{project_id}", None, None, None, [1]]


# This is made by Lumen.
def build_get_entity_payload(entity_id: str) -> list[Any]:
    """Build inner batchexecute JSON payload for ``wDg3C`` direct entity lookup."""
    return [None, [entity_id]]


# This is made by Lumen.
def build_patch_character_payload(
    project_id: str,
    entity_id: str,
    *,
    new_name: str | None = None,
    voice: str | None = None,
    clear_voice: bool = False,
    personality: str | None = None,
    clear_personality: bool = False,
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``rzMKMb`` character metadata update.

    Combines any subset of ``display_name``, ``audio_references`` (set or clear),
    and ``personality_notes`` (set or clear) into a single ``rzMKMb`` request.
    """
    if voice is not None and clear_voice:
        msg = "voice and clear_voice are mutually exclusive"
        raise ValueError(msg)
    if personality is not None and clear_personality:
        msg = "personality and clear_personality are mutually exclusive"
        raise ValueError(msg)
    if personality == "":
        personality = None
        clear_personality = True

    masks: list[str] = []
    if new_name is not None:
        masks.append(MASK_DISPLAY_NAME)
    if voice is not None or clear_voice:
        masks.append(MASK_AUDIO_REFERENCES)
    if personality is not None or clear_personality:
        masks.append(MASK_PERSONALITY_NOTES)
    if not masks:
        msg = "build_patch_character_payload requires at least one field mutation"
        raise ValueError(msg)

    entity_info: list[Any] = [None, new_name]
    has_char_info = voice is not None or clear_voice or personality is not None or clear_personality
    if has_char_info:
        char_info: list[Any] = [
            None,
            [[None, voice.strip().lower()]] if voice is not None else None,
            _normalize_lf(personality) if personality is not None else None,
        ]
        while char_info and char_info[-1] is None:
            char_info.pop()
        entity_info.append(char_info)
    return [[project_id, entity_id, None, entity_info], [masks]]


# This is made by Lumen.
def build_delete_character_image_payload(
    project_id: str, entity_id: str, slot_index: int
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``LXpojc`` character slot delete."""
    if slot_index not in (SLOT_PORTRAIT, SLOT_BODY):
        msg = f"slot_index must be 0 (portrait) or 1 (body), got {slot_index}"
        raise ValueError(msg)
    return [None, project_id, entity_id, slot_index]


# This is made by Lumen.
def build_bind_character_image_payload(
    media_id: str,
    project_id: str,
    entity_id: str,
    slot_index: int,
    *,
    request_ids: tuple[str, str] | None = None,
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``Sc7aEb`` bind-media-to-character-slot."""
    if slot_index not in (SLOT_PORTRAIT, SLOT_BODY):
        msg = f"slot_index must be 0 (portrait) or 1 (body), got {slot_index}"
        raise ValueError(msg)
    req_a, req_b = request_ids or (str(uuid.uuid4()).upper(), str(uuid.uuid4()).upper())
    return [
        media_id,
        None,
        None,
        project_id,
        None,
        None,
        None,
        [None, None, [entity_id, [slot_index]]],
        None,
        req_a,
        req_b,
    ]


# ---------------------------------------------------------------------------
# Pure response parsers & resolvers (zero signed URLs exposed)
# ---------------------------------------------------------------------------


def _as_list(node: object) -> list[Any] | None:
    return cast("list[Any]", node) if isinstance(node, list) else None


def _as_str(node: object) -> str | None:
    return node if isinstance(node, str) and node else None


def _at(node: object, *path: int) -> Any:
    current: Any = node
    for idx in path:
        items = _as_list(current)
        if items is None or idx >= len(items):
            return None
        current = items[idx]
    return current


def _extract_slot_occupancy(parts: list[Any]) -> tuple[bool, bool]:
    images = _as_list(parts[0]) if parts else None
    if images is None:
        return False, False
    slot0 = _as_list(images[0]) if len(images) > 0 else None
    slot1 = _as_list(images[1]) if len(images) > 1 else None
    return (
        bool(slot0 and _as_str(slot0[0])),
        bool(slot1 and _as_str(slot1[0])),
    )


def _parse_character_row(
    row: object,
    *,
    rpcid: str,
    fallback_thumbnail_media_id: str | None = None,
    include_archived: bool = False,
) -> tuple[Character, tuple[bool, bool]] | None:
    cells = _as_list(row)
    info = _as_list(cells[3]) if cells and len(cells) > 3 else None
    project = _as_str(cells[0]) if cells else None
    entity = _as_str(cells[1]) if cells and len(cells) > 1 else None
    if (
        cells is None
        or info is None
        or project is None
        or entity is None
        or len(info) < 2
        or type(info[0]) is not int
    ):
        raise WireFormatError(
            detail=f"batchexecute {rpcid} character row missing [project, entity, _, [kind, name]]",
            route=f"batchexecute:{rpcid}",
        )
    if info[0] != 1:
        return None
    if not include_archived and len(info) > 4 and info[4] is True:
        return None
    raw_parts = info[2] if len(info) > 2 else None
    parts = _as_list(raw_parts) if raw_parts is not None else []
    if raw_parts is not None and parts is None:
        raise WireFormatError(
            detail=f"batchexecute {rpcid} character parts (info[2]) is not a list",
            route=f"batchexecute:{rpcid}",
        )
    assert parts is not None
    workflow_ids = _parse_workflow_ids(parts, rpcid=rpcid)
    voice = _parse_voice(parts, rpcid=rpcid)
    personality = _as_str(parts[2]) if len(parts) > 2 else None
    thumb = _as_str(cells[4]) if len(cells) > 4 else None
    char = Character(
        entity_id=entity,
        display_name=_as_str(info[1]) or "",
        project_id=project,
        workflow_ids=workflow_ids,
        voice=voice,
        personality=personality,
        thumbnail_media_id=thumb or fallback_thumbnail_media_id,
    )
    return char, _extract_slot_occupancy(parts)


def _parse_workflow_ids(parts: list[Any], *, rpcid: str) -> tuple[str, ...]:
    images_cell = parts[0] if parts else None
    images = _as_list(images_cell)
    if images_cell is not None and images is None:
        raise WireFormatError(
            detail=f"batchexecute {rpcid} character images are not a list",
            route=f"batchexecute:{rpcid}",
        )
    ids: list[str] = []
    for ref in images or []:
        ref_cells = _as_list(ref)
        if ref_cells is None:
            raise WireFormatError(
                detail=f"batchexecute {rpcid} character image ref is not a list",
                route=f"batchexecute:{rpcid}",
            )
        if ref_cells and (wf := _as_str(ref_cells[0])) is not None:
            ids.append(wf)
    return tuple(ids)


def _parse_voice(parts: list[Any], *, rpcid: str) -> str | None:
    voice_cell = parts[1] if len(parts) > 1 else None
    voice_refs = _as_list(voice_cell)
    if voice_cell is not None and voice_refs is None:
        raise WireFormatError(
            detail=f"batchexecute {rpcid} character audio_references is not a list",
            route=f"batchexecute:{rpcid}",
        )
    if not voice_refs:
        return None
    first = _as_list(voice_refs[0])
    if first is None or len(first) < 2:
        raise WireFormatError(
            detail=f"batchexecute {rpcid} character voice ref missing [_, wire_id]",
            route=f"batchexecute:{rpcid}",
        )
    wire_id = _as_str(first[1])
    return voice_from_wire(wire_id) if wire_id else None


# This is made by Lumen.
def parse_project_characters(
    project_id: str, zzl0ze_payload: object
) -> list[tuple[Character, tuple[bool, bool]]]:
    """Decode active ``Zzl0ze`` slot 5 characters with ``(slot0_occupied, slot1_occupied)``."""
    top = _as_list(zzl0ze_payload)
    if top is None or len(top) <= _SLOT_CHARACTERS:
        raise WireFormatError(
            detail=f"batchexecute {PROJECT_READ_RPC} payload is not the 8-slot project read",
            route=f"batchexecute:{PROJECT_READ_RPC}",
        )
    rows_cell = top[_SLOT_CHARACTERS]
    if rows_cell is not None and _as_list(rows_cell) is None:
        raise WireFormatError(
            detail=f"batchexecute {PROJECT_READ_RPC} slot 5 (characters) is not a list",
            route=f"batchexecute:{PROJECT_READ_RPC}",
        )
    parsed: list[tuple[Character, tuple[bool, bool]]] = []
    for raw_row in _as_list(rows_cell) or []:
        item = _parse_character_row(raw_row, rpcid=PROJECT_READ_RPC)
        if item is not None and item[0].project_id == project_id:
            parsed.append(item)
    return parsed


# This is made by Lumen.
def parse_patch_character_response(
    payload: object,
    *,
    expected_entity_id: str,
    rpcid: str = PATCH_CHARACTER_RPC,
    fallback_thumbnail_media_id: str | None = None,
) -> Character:
    """Decode ``rzMKMb`` or ``LXpojc`` echo into :class:`Character`."""
    rows = _as_list(payload)
    if not rows:
        raise WireFormatError(
            detail=f"batchexecute {rpcid} reply carries no character row",
            route=f"batchexecute:{rpcid}",
        )
    parsed = _parse_character_row(
        rows[0],
        rpcid=rpcid,
        fallback_thumbnail_media_id=fallback_thumbnail_media_id,
    )
    if parsed is None:
        raise WireFormatError(
            detail=f"batchexecute {rpcid} reply did not decode to an active character",
            route=f"batchexecute:{rpcid}",
        )
    char = parsed[0]
    if char.entity_id != expected_entity_id:
        raise WireFormatError(
            detail=(
                f"{rpcid} entity ID mismatch: expected {expected_entity_id}, got {char.entity_id!r}"
            ),
            route=f"batchexecute:{rpcid}",
        )
    return char


# This is made by Lumen.
def parse_get_entity_response(
    payload: object,
    *,
    expected_entity_id: str,
    expected_project_id: str | None = None,
    fallback_thumbnail_media_id: str | None = None,
) -> tuple[Character, tuple[bool, bool]] | None:
    """Decode ``wDg3C`` direct entity lookup into ``(Character, (slot0, slot1))`` or ``None``."""
    rows_node: Any = _at(payload, 0, 0)
    rows = _as_list(rows_node)
    if not rows:
        return None
    for row in rows:
        parsed = _parse_character_row(
            row,
            rpcid=GET_ENTITY_RPC,
            fallback_thumbnail_media_id=fallback_thumbnail_media_id,
        )
        if parsed is None:
            continue
        char = parsed[0]
        if char.entity_id != expected_entity_id:
            continue
        if expected_project_id is not None and char.project_id != expected_project_id:
            return None
        return parsed
    return None


# This is made by Lumen.
def parse_bind_character_image_response(
    payload: object,
    *,
    expected_entity_id: str,
) -> tuple[str, str]:
    """Decode ``Sc7aEb`` reply into ``(workflow_id, media_id)`` bound to ``expected_entity_id``."""
    rows = _as_list(payload)
    media_row = _as_list(rows[0]) if rows else None
    wf_row = _as_list(rows[1]) if rows and len(rows) > 1 else None
    media_id = _as_str(media_row[0]) if media_row else None
    workflow_id = _as_str(wf_row[0]) if wf_row else None
    bound_entity = _as_str(wf_row[5]) if wf_row and len(wf_row) > 5 else None
    if media_id is None or workflow_id is None:
        raise WireFormatError(
            detail=f"batchexecute {BIND_IMAGE_SLOT_RPC} reply missing media_id or workflow_id",
            route=f"batchexecute:{BIND_IMAGE_SLOT_RPC}",
        )
    if bound_entity != expected_entity_id:
        raise WireFormatError(
            detail=(
                f"{BIND_IMAGE_SLOT_RPC} image bound to {bound_entity!r}, "
                f"expected {expected_entity_id!r}"
            ),
            route=f"batchexecute:{BIND_IMAGE_SLOT_RPC}",
        )
    return workflow_id, media_id


# This is made by Lumen.
def resolve_character_selector(
    characters: Sequence[tuple[Character, tuple[bool, bool]]],
    *,
    entity_id: str | None = None,
    name: str | None = None,
) -> tuple[Character, tuple[bool, bool]]:
    """Select one character by exact ``entity_id`` or exact ``name`` (matching ``show``/``rm``)."""
    if (entity_id is None) == (name is None):
        msg = "Provide exactly one of entity_id or name"
        raise ValueError(msg)
    if entity_id is not None:
        matches = [item for item in characters if item[0].entity_id == entity_id]
        lookup = entity_id
    else:
        assert name is not None
        matches = [item for item in characters if item[0].display_name == name]
        lookup = repr(name)
    if not matches:
        raise ConfigurationError(
            detail=f"character not found: {lookup}",
            route=f"batchexecute:{PROJECT_READ_RPC}",
            remediation_hint="Run `gflow character list` to see available characters.",
        )
    if len(matches) > 1:
        ids = ", ".join(item[0].entity_id for item in matches)
        raise ConfigurationError(
            detail=f"ambiguous character name {name!r} matches multiple entities: {ids}",
            route=f"batchexecute:{PROJECT_READ_RPC}",
            remediation_hint="Use --id to select one character unambiguously.",
        )
    return matches[0]


def _index_project_media_ids(zzl0ze_payload: object) -> tuple[set[str], dict[str, str]]:
    """Return ``(media_id_set, workflow_id_to_media_id)`` from ``Zzl0ze`` slots 1 and 2."""
    top = _as_list(zzl0ze_payload) or []
    media_ids: set[str] = set()
    wf_to_media: dict[str, str] = {}
    for raw_wf in _as_list(_at(top, _SLOT_WORKFLOWS)) or []:
        wf_id = _as_str(_at(raw_wf, 0))
        primary_mid = _as_str(_at(raw_wf, 3, 4))
        if wf_id is not None and primary_mid is not None:
            wf_to_media[wf_id] = primary_mid
    for raw_media in _as_list(_at(top, _SLOT_MEDIA)) or []:
        mid = _as_str(_at(raw_media, 0))
        wf_id = _as_str(_at(raw_media, 2))
        if mid is not None:
            media_ids.add(mid)
            if wf_id is not None and wf_id not in wf_to_media:
                wf_to_media[wf_id] = mid
    return media_ids, wf_to_media


async def _resolve_uuid_media_id(
    caller: _RpcCaller,
    raw_uuid: str,
    project_id: str,
    media_ids: set[str],
    wf_to_media: dict[str, str],
) -> str:
    """Resolve an existing project media or workflow UUID into its ``media_id``."""
    clean = raw_uuid.strip()
    if clean in media_ids:
        return clean
    if clean in wf_to_media:
        return wf_to_media[clean]
    raw_media: Any = None
    try:
        raw_media = await caller(
            GET_MEDIA_RPC,
            [clean],
            f"/project/{project_id}",
            f"Media {clean!r}",
        )
    except FlowApiError as exc:
        if exc.code != _GRPC_NOT_FOUND:
            raise
    if raw_media is not None:
        mid = _as_str(_at(raw_media, 0))
        mid_project = _as_str(_at(raw_media, 1))
        if mid is not None and mid_project == project_id:
            return mid
        if mid is not None and mid_project != project_id:
            raise FlowApiError(
                f"Media {clean!r} does not belong to project {project_id!r}",
                status=404,
                code=_GRPC_NOT_FOUND,
                route=f"batchexecute:{GET_MEDIA_RPC}",
                charged="no",
            )
    raise FlowApiError(
        f"Image reference {clean!r} not found in project {project_id!r} on flow.google.com",
        status=404,
        code=_GRPC_NOT_FOUND,
        route=f"batchexecute:{PROJECT_READ_RPC}",
        charged="no",
    )


# ---------------------------------------------------------------------------
# Batchexecute wire helpers (direct HTTP + Playwright page fallback)
# ---------------------------------------------------------------------------


def _build_batchexecute_post(
    rpcid: str,
    payload_obj: list[Any],
    *,
    at: str,
    fsid: str | None,
    bl: str | None,
    source_path: str,
) -> tuple[str, str]:
    params: dict[str, str] = {
        "rpcids": rpcid,
        "source-path": source_path,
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


def _rpc_rejection_error(
    rpcid: str,
    code: int | None,
    *,
    http_status: int,
    target_label: str | None = None,
) -> FlowApiError:
    if code == _GRPC_NOT_FOUND:
        label = target_label or "Resource"
        return FlowApiError(
            f"{label} not found on flow.google.com (rpc={rpcid}, code={code})",
            status=404,
            code=code,
            route=f"batchexecute:{rpcid}",
            charged="no",
        )
    return FlowApiError(
        f"{rpcid} rejected by Flow (code={code})",
        status=http_status,
        code=code,
        route=f"batchexecute:{rpcid}",
        charged="no",
    )


def _decode_rpc_body(
    rpcid: str,
    text: str,
    *,
    http_status: int,
    target_label: str | None = None,
    direct: bool = False,
) -> Any:
    frames = [p for r, p in parse_frames(text) if r == rpcid]
    if frames:
        return frames[0]
    errors = rpc_errors(text)
    codes = [e.code for e in errors if e.code is not None]
    if codes:
        raise _rpc_rejection_error(
            rpcid, codes[0], http_status=http_status, target_label=target_label
        )
    if direct:
        raise WireReadUnavailable(WireFallbackReason.UNPARSEABLE)
    raise _rpc_rejection_error(rpcid, None, http_status=http_status, target_label=target_label)


async def _direct_headers(
    profile_dir: Path,
    *,
    settings: Settings | None = None,
) -> dict[str, str]:
    resolved = settings or get_settings()
    if not resolved.wire_reads:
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
    rpcid: str,
    payload_obj: list[Any],
    *,
    source_path: str,
    target_label: str | None = None,
) -> Any:
    try:
        tokens = await flow_wire.shell_tokens(client, profile_dir, headers)
        url, body = _build_batchexecute_post(
            rpcid,
            payload_obj,
            at=tokens.at,
            fsid=tokens.fsid,
            bl=tokens.bl,
            source_path=source_path,
        )
        post_headers = {
            **headers,
            "content-type": "application/x-www-form-urlencoded;charset=UTF-8",
            "x-same-domain": "1",
            "origin": _ORIGIN,
            "referer": f"{_ORIGIN}{source_path}",
            "sec-fetch-site": "same-origin",
            "sec-fetch-mode": "cors",
            "sec-fetch-dest": "empty",
        }
        resp = await client.post(url, content=body, headers=post_headers)
    except (TimeoutError, httpx.TransportError):
        raise WireReadUnavailable(WireFallbackReason.NETWORK) from None
    _check_direct_status(resp.status_code, profile_dir, rpcid)
    try:
        return _decode_rpc_body(
            rpcid, resp.text, http_status=resp.status_code, target_label=target_label, direct=True
        )
    except WireReadUnavailable:
        flow_wire.forget_tokens(profile_dir)
        raise


async def _page_tokens(page: Page, source_path: str) -> tuple[str, str | None, str | None]:
    target = f"{_ORIGIN}{source_path}"
    cur = getattr(page, "url", "") or ""
    if not cur.startswith(_ORIGIN):
        await page.goto(target, wait_until="domcontentloaded", timeout=45_000)
        await raise_if_known_landing(page, requested=target, at="lumen.characters")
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
    source_path: str,
    target_label: str | None = None,
) -> Any:
    at, fsid, bl = await _page_tokens(page, source_path)
    url, body = _build_batchexecute_post(
        rpcid, payload_obj, at=at, fsid=fsid, bl=bl, source_path=source_path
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
    return _decode_rpc_body(
        rpcid, text, http_status=status, target_label=target_label, direct=False
    )


_T = TypeVar("_T")


async def _run_with_fallback(
    profile_dir: Path,
    *,
    settings: Settings | None,
    direct_fn: Callable[[httpx.AsyncClient, dict[str, str]], Awaitable[_T]],
    page_fn: Callable[[Page], Awaitable[_T]],
    op_name: str,
) -> _T:
    try:
        headers = await _direct_headers(profile_dir, settings=settings)
        async with httpx.AsyncClient(
            follow_redirects=False,
            trust_env=False,
            timeout=httpx.Timeout(_RPC_TIMEOUT_S, connect=_CONNECT_TIMEOUT_S),
            cookies=CookieJar(policy=DefaultCookiePolicy(allowed_domains=[])),
        ) as http_client:
            return await direct_fn(http_client, headers)
    except WireReadUnavailable as exc:
        log.info("lumen.characters.wire_fallback", op=op_name, reason=exc.reason.value)

    async with FlowApiClient(profile_dir=profile_dir, settings=settings) as client:
        page = await client._checkout_page()  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
        try:
            return await page_fn(page)
        finally:
            client._checkin_page(page)  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]


def _make_direct_caller(
    client: httpx.AsyncClient, profile_dir: Path, headers: dict[str, str]
) -> _RpcCaller:
    async def _call(rpcid: str, payload: list[Any], source_path: str, label: str | None) -> Any:
        return await _direct_rpc(
            client,
            profile_dir,
            headers,
            rpcid,
            payload,
            source_path=source_path,
            target_label=label,
        )

    return _call


def _make_page_caller(page: Page) -> _RpcCaller:
    async def _call(rpcid: str, payload: list[Any], source_path: str, label: str | None) -> Any:
        return await _page_rpc(page, rpcid, payload, source_path=source_path, target_label=label)

    return _call


# ---------------------------------------------------------------------------
# Local image validation & upload helpers
# ---------------------------------------------------------------------------


async def _classify_image_ref(ref: str | None) -> tuple[str | None, Path | None]:
    """Return ``(uuid_ref, local_path)`` after validating local image files offline."""
    if ref is None:
        return None, None
    cleaned = ref.strip()
    if is_media_uuid(cleaned):
        return cleaned, None
    path = Path(cleaned)
    try:
        await validate_image_file(path)
    except (OSError, ValueError) as exc:
        raise ConfigurationError(
            detail=f"cannot use {path.name} as a character image: {exc}"
        ) from exc
    return None, path


async def _upload_local_images(
    profile_dir: Path,
    project_id: str,
    *,
    face_path: Path | None,
    body_path: Path | None,
    settings: Settings | None,
) -> tuple[str | None, str | None]:
    """Upload requested local image files via FlowApiClient before any slot deletion."""
    if face_path is None and body_path is None:
        return None, None
    face_mid: str | None = None
    body_mid: str | None = None
    async with FlowApiClient(profile_dir=profile_dir, settings=settings) as client:
        if face_path is not None:
            face_mid = (await client.upload_image(project_id, face_path)).name
        if body_path is not None:
            body_mid = (await client.upload_image(project_id, body_path)).name
    return face_mid, body_mid


# ---------------------------------------------------------------------------
# Internal resolve & apply steps
# ---------------------------------------------------------------------------


async def _resolve_target_character(
    caller: _RpcCaller,
    project_id: str,
    *,
    entity_id: str | None,
    name: str | None,
    face_uuid: str | None,
    body_uuid: str | None,
    need_live_slots: bool,
) -> _ResolvedTarget:
    source_path = f"/project/{project_id}"
    zzl = await caller(
        PROJECT_READ_RPC,
        build_project_read_payload(project_id),
        source_path,
        f"Project {project_id!r}",
    )
    characters = parse_project_characters(project_id, zzl)
    selected: tuple[Character, tuple[bool, bool]] | None = None
    try:
        selected = resolve_character_selector(characters, entity_id=entity_id, name=name)
    except ConfigurationError:
        if entity_id is None:
            raise
        # Handle Zzl0ze eventual-consistency lag right after create via wDg3C.
        raw_ent = await caller(
            GET_ENTITY_RPC,
            build_get_entity_payload(entity_id),
            f"/project/{project_id}/character/{entity_id}",
            f"Character {entity_id!r}",
        )
        selected = parse_get_entity_response(
            raw_ent,
            expected_entity_id=entity_id,
            expected_project_id=project_id,
        )
        if selected is None:
            raise

    char, (slot0, slot1) = selected
    if need_live_slots:
        raw_live = await caller(
            GET_ENTITY_RPC,
            build_get_entity_payload(char.entity_id),
            f"/project/{project_id}/character/{char.entity_id}",
            f"Character {char.entity_id!r}",
        )
        live = parse_get_entity_response(
            raw_live,
            expected_entity_id=char.entity_id,
            expected_project_id=project_id,
            fallback_thumbnail_media_id=char.thumbnail_media_id,
        )
        if live is not None:
            char, (slot0, slot1) = live

    media_ids, wf_to_media = _index_project_media_ids(zzl)
    resolved_face = (
        await _resolve_uuid_media_id(caller, face_uuid, project_id, media_ids, wf_to_media)
        if face_uuid is not None
        else None
    )
    resolved_body = (
        await _resolve_uuid_media_id(caller, body_uuid, project_id, media_ids, wf_to_media)
        if body_uuid is not None
        else None
    )
    return _ResolvedTarget(
        character=char,
        slot0_occupied=slot0,
        slot1_occupied=slot1,
        face_uuid_media_id=resolved_face,
        body_uuid_media_id=resolved_body,
    )


async def _replace_slot_image(
    caller: _RpcCaller,
    *,
    project_id: str,
    entity_id: str,
    slot_index: int,
    media_id: str,
    currently_occupied: bool,
) -> tuple[str, str]:
    source_path = f"/project/{project_id}/character/{entity_id}"
    label = f"Character {entity_id!r}"
    if currently_occupied:
        await caller(
            DELETE_IMAGE_SLOT_RPC,
            build_delete_character_image_payload(project_id, entity_id, slot_index),
            source_path,
            label,
        )
    raw_bind = await caller(
        BIND_IMAGE_SLOT_RPC,
        build_bind_character_image_payload(media_id, project_id, entity_id, slot_index),
        source_path,
        label,
    )
    return parse_bind_character_image_response(raw_bind, expected_entity_id=entity_id)


async def _apply_character_mutations(
    caller: _RpcCaller,
    *,
    project_id: str,
    target: _ResolvedTarget,
    edit: CharacterEditRequest,
    face_media_id: str | None,
    body_media_id: str | None,
) -> Character:
    entity_id = target.character.entity_id
    source_path = f"/project/{project_id}/character/{entity_id}"
    label = f"Character {entity_id!r}"
    thumb_id = target.character.thumbnail_media_id
    last_delete_raw: Any = None
    bound_image = False

    if face_media_id is not None:
        _, thumb_id = await _replace_slot_image(
            caller,
            project_id=project_id,
            entity_id=entity_id,
            slot_index=SLOT_PORTRAIT,
            media_id=face_media_id,
            currently_occupied=target.slot0_occupied,
        )
        bound_image = True

    if edit.clear_body:
        last_delete_raw = await caller(
            DELETE_IMAGE_SLOT_RPC,
            build_delete_character_image_payload(project_id, entity_id, SLOT_BODY),
            source_path,
            label,
        )
    elif body_media_id is not None:
        await _replace_slot_image(
            caller,
            project_id=project_id,
            entity_id=entity_id,
            slot_index=SLOT_BODY,
            media_id=body_media_id,
            currently_occupied=target.slot1_occupied,
        )
        bound_image = True

    if edit.has_metadata_changes():
        raw_patch = await caller(
            PATCH_CHARACTER_RPC,
            build_patch_character_payload(
                project_id,
                entity_id,
                new_name=edit.new_name,
                voice=edit.voice,
                clear_voice=edit.clear_voice,
                personality=edit.personality,
                clear_personality=edit.clear_personality,
            ),
            source_path,
            label,
        )
        return parse_patch_character_response(
            raw_patch,
            expected_entity_id=entity_id,
            rpcid=PATCH_CHARACTER_RPC,
            fallback_thumbnail_media_id=thumb_id,
        )

    if bound_image:
        raw_ent = await caller(
            GET_ENTITY_RPC,
            build_get_entity_payload(entity_id),
            source_path,
            label,
        )
        live = parse_get_entity_response(
            raw_ent,
            expected_entity_id=entity_id,
            expected_project_id=project_id,
            fallback_thumbnail_media_id=thumb_id,
        )
        if live is not None:
            return live[0]
        raise WireFormatError(
            detail=f"{GET_ENTITY_RPC} returned no character row for {entity_id} after image update",
            route=f"batchexecute:{GET_ENTITY_RPC}",
        )

    return parse_patch_character_response(
        last_delete_raw,
        expected_entity_id=entity_id,
        rpcid=DELETE_IMAGE_SLOT_RPC,
        fallback_thumbnail_media_id=thumb_id,
    )


# ---------------------------------------------------------------------------
# Public module-level operation
# ---------------------------------------------------------------------------


# This is made by Lumen.
async def edit_remote_character(
    profile_dir: Path,
    project_id: str,
    *,
    entity_id: str | None = None,
    name: str | None = None,
    edit: CharacterEditRequest,
    settings: Settings | None = None,
) -> Character:
    """Update a Flow Character's metadata and/or portrait/body image slots (0 credits)."""
    if not edit.has_any_changes():
        msg = "At least one character field mutation is required."
        raise ValueError(msg)

    face_uuid, face_path = await _classify_image_ref(edit.image_ref)
    body_uuid, body_path = await _classify_image_ref(edit.body_image_ref)
    need_live_slots = edit.has_image_changes()

    if face_path is None and body_path is None:
        # Pure direct-HTTP path (no browser required for metadata, clear-body, or UUID swaps).
        async def _run_all(caller: _RpcCaller) -> Character:
            target = await _resolve_target_character(
                caller,
                project_id,
                entity_id=entity_id,
                name=name,
                face_uuid=face_uuid,
                body_uuid=body_uuid,
                need_live_slots=need_live_slots,
            )
            return await _apply_character_mutations(
                caller,
                project_id=project_id,
                target=target,
                edit=edit,
                face_media_id=target.face_uuid_media_id,
                body_media_id=target.body_uuid_media_id,
            )

        return await _run_with_fallback(
            profile_dir,
            settings=settings,
            direct_fn=lambda c, h: _run_all(_make_direct_caller(c, profile_dir, h)),
            page_fn=lambda p: _run_all(_make_page_caller(p)),
            op_name="edit",
        )

    # Local image file(s) provided: resolve target first (fail fast before uploading),
    # upload files via FlowApiClient before clearing any existing slot, then apply wire patches.
    target = await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _resolve_target_character(
            _make_direct_caller(c, profile_dir, h),
            project_id,
            entity_id=entity_id,
            name=name,
            face_uuid=face_uuid,
            body_uuid=body_uuid,
            need_live_slots=need_live_slots,
        ),
        page_fn=lambda p: _resolve_target_character(
            _make_page_caller(p),
            project_id,
            entity_id=entity_id,
            name=name,
            face_uuid=face_uuid,
            body_uuid=body_uuid,
            need_live_slots=need_live_slots,
        ),
        op_name="resolve",
    )
    uploaded_face, uploaded_body = await _upload_local_images(
        profile_dir,
        project_id,
        face_path=face_path,
        body_path=body_path,
        settings=settings,
    )
    face_media_id = uploaded_face or target.face_uuid_media_id
    body_media_id = uploaded_body or target.body_uuid_media_id
    return await _run_with_fallback(
        profile_dir,
        settings=settings,
        direct_fn=lambda c, h: _apply_character_mutations(
            _make_direct_caller(c, profile_dir, h),
            project_id=project_id,
            target=target,
            edit=edit,
            face_media_id=face_media_id,
            body_media_id=body_media_id,
        ),
        page_fn=lambda p: _apply_character_mutations(
            _make_page_caller(p),
            project_id=project_id,
            target=target,
            edit=edit,
            face_media_id=face_media_id,
            body_media_id=body_media_id,
        ),
        op_name="edit",
    )
