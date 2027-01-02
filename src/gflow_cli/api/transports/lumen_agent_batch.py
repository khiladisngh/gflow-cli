"""Flow Agent Batch Workflows (``gflow agent batch``) on flow.google.com.

# This is made by Lumen.

Orchestrates multi-image batch generation through :mod:`gflow_cli.api.transports.lumen_agent_chat`,
with deterministic optimal 1-to-1 prompt-to-output matching, prompt-matched downloads via
:mod:`gflow_cli.api.transports.lumen_media`, automated workspace housekeeping (rename, collection
organization via :mod:`gflow_cli.api.transports.lumen_collections`, optional unmatched trash via
:mod:`gflow_cli.services.media_trash`), and strict fail-closed cumulative credit-spend guarding.

Zero signed CDN URLs, cookies, or tokens are exposed in any public DTO, JSON output, or report.
"""

# This is made by Lumen.
from __future__ import annotations

import asyncio
import inspect
import json
import random
import re
import tomllib
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast

from gflow_cli.api.client import FlowApiClient
from gflow_cli.api.transports import (
    _lumen_wire,
    lumen_agent_chat,
    lumen_agent_threads,
    lumen_collections,
    lumen_media,
)
from gflow_cli.api.video import is_media_uuid
from gflow_cli.config import Settings, get_settings
from gflow_cli.errors import (
    ConfigurationError,
    FlowApiError,
    RateLimitError,
    TransportTimeoutError,
    WafRejectionError,
)
from gflow_cli.services import media_trash

_DEFAULT_TRASH_MEDIA_SERVICE = media_trash.trash_media_service

if TYPE_CHECKING:
    from collections.abc import Sequence

DEFAULT_BATCH_MODEL = "Nano Banana 2.1"
_AGENT_MODEL_ALIAS_LABELS: dict[str, str] = {
    "nano2": "Nano Banana 2.1",
    "nano21": "Nano Banana 2.1",
    "nano2.1": "Nano Banana 2.1",
    "nano-2.1": "Nano Banana 2.1",
    "narwhal": "Nano Banana 2.1",
    "beluga": "Nano Banana 2.1",
    "nano3": "Nano Banana 3",
    "nano-3": "Nano Banana 3",
    "nano_3": "Nano Banana 3",
    "nano-banana-3": "Nano Banana 3",
    "nano_banana_3": "Nano Banana 3",
    "nanobanana3": "Nano Banana 3",
    "beluga_thinking_med": "Nano Banana 3",
    "beluga-thinking-med": "Nano Banana 3",
    "nano2-lite": "Nano Banana 2 Lite",
    "harbor_seal": "Nano Banana 2 Lite",
}
_RETIRED_AGENT_IMAGE_MODELS: dict[str, str] = {
    "nano-pro": "nano3",
    "nanopro": "nano3",
    "gem_pix_2": "nano3",
    "nano banana pro": "nano3",
    "image4": "nano3",
    "imagen 4": "nano3",
    "imagen4": "nano3",
}


def _resolve_agent_model_label(model: str) -> str:
    """Map CLI aliases (such as ``nano3``) to Flow Agent's natural-language model labels."""
    cleaned = " ".join(model.strip().split())
    lowered = cleaned.lower()
    if replacement := _RETIRED_AGENT_IMAGE_MODELS.get(lowered):
        msg = f"Flow has retired image model {cleaned!r}; use --model {replacement} instead."
        raise ConfigurationError(msg, charged="no", next_action="fix_input")
    return _AGENT_MODEL_ALIAS_LABELS.get(lowered, cleaned) or DEFAULT_BATCH_MODEL


DEFAULT_CHUNK_SIZE = 4
MIN_CHUNK_SIZE = 1
MAX_CHUNK_SIZE = 24
MAX_TURN_REFS = 14
_STRAGGLER_POLL_DELAYS_S: tuple[float, ...] = (4.0, 8.0, 12.0, 16.0)
_MAX_STEM_LEN = 120
_POOL_REF_TOKEN_RE = re.compile(r"\{\{ref\d*\}\}|\{ref(\d*)\}", re.IGNORECASE)
_PROSE_IMAGE_INDEX_RE = re.compile(r"\bimages?\s+\d+\b", re.IGNORECASE)

AgentBatchMode = Literal["auto", "single-turn", "per-item"]
ResolvedBatchMode = Literal["single-turn", "per-item"]
AgentBatchStatus = Literal["completed", "partial", "awaiting_approval", "failed"]
AgentBatchItemStatus = Literal["matched", "unmatched", "failed", "awaiting_approval", "skipped"]
MatchMethod = Literal["exact", "prompt_similarity", "positional", "single_item"]

_SIGNED_URL_RE = _lumen_wire.SIGNED_URL_RE
_TOKEN_RE = re.compile(r"[a-z0-9]+")
_NON_SAFE_STEM_RE = re.compile(r"[^A-Za-z0-9_-]+")
_KNOWN_IMAGE_EXTS: frozenset[str] = frozenset({".jpg", ".jpeg", ".png", ".webp", ".gif"})
_WINDOWS_RESERVED_STEMS: frozenset[str] = frozenset(
    {
        "con",
        "prn",
        "aux",
        "nul",
        *(f"com{i}" for i in range(1, 10)),
        *(f"lpt{i}" for i in range(1, 10)),
    }
)
_STOPWORDS: frozenset[str] = frozenset(
    {
        "a",
        "an",
        "and",
        "are",
        "as",
        "at",
        "by",
        "for",
        "from",
        "generate",
        "image",
        "in",
        "into",
        "is",
        "of",
        "on",
        "or",
        "photo",
        "picture",
        "the",
        "to",
        "with",
    }
)


# ---------------------------------------------------------------------------
# Public frozen DTOs (zero signed URLs exposed anywhere)
# ---------------------------------------------------------------------------


# This is made by Lumen.
_strip_signed_urls = _lumen_wire.strip_signed_urls


def _clean_opt(text: str | None) -> str | None:
    return _strip_signed_urls(text) if text is not None else None


# This is made by Lumen.
@dataclass(frozen=True)
class AgentBatchItem:
    """One validated batch item from a JSON/TOML manifest or ``--prompt`` option."""

    id: str
    prompt: str
    name: str | None = None
    filename: str | None = None
    aspect_ratio: str | None = None
    model: str | None = None
    refs: tuple[str, ...] = ()
    characters: tuple[str, ...] = ()
    collection: str | None = None


# This is made by Lumen.
@dataclass(frozen=True)
class AgentBatchRequest:
    """Validated inputs for running ``gflow agent batch``."""

    project_id: str
    items: tuple[AgentBatchItem, ...]
    mode: AgentBatchMode = "auto"
    chunk_size: int = DEFAULT_CHUNK_SIZE
    thread_id: str | None = None
    separate_threads: bool = False
    default_model: str = DEFAULT_BATCH_MODEL
    default_aspect: str | None = None
    refs: tuple[str, ...] = ()
    characters: tuple[str, ...] = ()
    out_dir: Path | None = None
    rename_outputs: bool = False
    collection: str | None = None
    trash_unmatched: bool = False
    approve_spend: bool = False
    max_credits: int = 0
    timeout_s: float = 240.0
    profile_name: str | None = None
    pool_refs: bool = False
    recover_stragglers: bool = True
    turn_delay: tuple[float, float] = (0.0, 0.0)


# This is made by Lumen.
@dataclass(frozen=True)
class AgentBatchItemResult:
    """Per-item outcome for one manifest entry (zero signed URLs)."""

    item_id: str
    prompt: str
    status: AgentBatchItemStatus
    thread_id: str | None = None
    turn_id: str | None = None
    media_id: str | None = None
    workflow_id: str | None = None
    media_type: str | None = None
    aspect_ratio: str | None = None
    model: str | None = None
    generated_prompt: str | None = None
    match_score: float = 0.0
    match_method: MatchMethod | None = None
    downloaded_path: Path | None = None
    renamed_title: str | None = None
    collection_id: str | None = None
    collection_name: str | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` and ``--report`` output (zero signed URLs)."""
        return {
            "item_id": self.item_id,
            "prompt": _strip_signed_urls(self.prompt),
            "status": self.status,
            "thread_id": self.thread_id,
            "turn_id": self.turn_id,
            "media_id": self.media_id,
            "workflow_id": self.workflow_id,
            "media_type": self.media_type,
            "aspect_ratio": self.aspect_ratio,
            "model": _clean_opt(self.model),
            "generated_prompt": _clean_opt(self.generated_prompt),
            "match_score": round(self.match_score, 4),
            "match_method": self.match_method,
            "downloaded_path": str(self.downloaded_path) if self.downloaded_path else None,
            "renamed_title": _clean_opt(self.renamed_title),
            "collection_id": self.collection_id,
            "collection_name": _clean_opt(self.collection_name),
            "error": _clean_opt(self.error),
        }


# This is made by Lumen.
@dataclass(frozen=True)
class AgentBatchSummary:
    """Aggregate counts across a completed, partial, halted, or failed batch."""

    total: int = 0
    matched: int = 0
    unmatched_items: int = 0
    failed: int = 0
    awaiting_approval: int = 0
    skipped: int = 0
    downloaded: int = 0
    renamed: int = 0
    organized: int = 0
    unmatched_outputs: int = 0
    trashed_unmatched: int = 0

    def to_dict(self) -> dict[str, int]:
        """Serialize summary counters for ``--json`` output."""
        return {
            "total": self.total,
            "matched": self.matched,
            "unmatched_items": self.unmatched_items,
            "failed": self.failed,
            "awaiting_approval": self.awaiting_approval,
            "skipped": self.skipped,
            "downloaded": self.downloaded,
            "renamed": self.renamed,
            "organized": self.organized,
            "unmatched_outputs": self.unmatched_outputs,
            "trashed_unmatched": self.trashed_unmatched,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class AgentBatchResult:
    """Structured batch workflow result (zero signed URLs)."""

    status: AgentBatchStatus
    project_id: str
    thread_id: str | None = None
    thread_ids: tuple[str, ...] = ()
    turn_ids: tuple[str, ...] = ()
    mode_used: ResolvedBatchMode = "single-turn"
    items: tuple[AgentBatchItemResult, ...] = ()
    unmatched_outputs: tuple[lumen_agent_threads.AgentGeneratedOutput, ...] = ()
    trashed_unmatched_ids: tuple[str, ...] = ()
    pending_permissions: tuple[lumen_agent_threads.AgentPermissionRequest, ...] = ()
    credits_approved: int = 0
    timed_out: bool = False
    timeout_detail: str | None = None
    summary: AgentBatchSummary = field(default_factory=AgentBatchSummary)

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` and ``--report`` output (zero signed URLs)."""
        return {
            "status": self.status,
            "project_id": self.project_id,
            "thread_id": self.thread_id,
            "thread_ids": list(self.thread_ids),
            "turn_ids": list(self.turn_ids),
            "mode_used": self.mode_used,
            "items": [item.to_dict() for item in self.items],
            "unmatched_outputs": [out.to_dict() for out in self.unmatched_outputs],
            "trashed_unmatched_ids": list(self.trashed_unmatched_ids),
            "pending_permissions": [perm.to_dict() for perm in self.pending_permissions],
            "credits_approved": self.credits_approved,
            "timed_out": self.timed_out,
            "timeout_detail": _clean_opt(self.timeout_detail),
            "summary": self.summary.to_dict(),
        }


# ---------------------------------------------------------------------------
# Pure manifest loading, validation & filename sanitization
# ---------------------------------------------------------------------------


# This is made by Lumen.
def sanitize_filename_stem(raw: str) -> str:
    """Sanitize a manifest ``filename`` or ``id`` into a traversal-free stem without dots.

    Rejects path separators, drive letters, ``..`` segments, null bytes, and Windows reserved
    device names. Strips a single trailing image extension (e.g. ``.jpg``) so
    :func:`lumen_media.download_remote_media` can append Flow's magic-byte extension cleanly.
    """
    cleaned = raw.strip()
    if not cleaned:
        msg = "Filename stem must not be empty or blank."
        raise ValueError(msg)
    if any(bad in cleaned for bad in ("/", "\\", ":", "\x00")) or ".." in cleaned:
        msg = f"Unsafe filename {raw!r}: path traversal or separator characters are not allowed."
        raise ValueError(msg)
    low = cleaned.lower()
    for ext in _KNOWN_IMAGE_EXTS:
        if low.endswith(ext) and len(cleaned) > len(ext):
            cleaned = cleaned[: -len(ext)]
            break
    sanitized = _NON_SAFE_STEM_RE.sub("_", cleaned).strip("_-")
    if not sanitized:
        msg = f"Unsafe filename {raw!r}: no valid filename characters remain after sanitization."
        raise ValueError(msg)
    if sanitized.lower() in _WINDOWS_RESERVED_STEMS:
        msg = f"Unsafe filename {raw!r}: reserved device name."
        raise ValueError(msg)
    return sanitized[:_MAX_STEM_LEN]


def _optional_str(entry: dict[str, Any], *keys: str, item_label: str) -> str | None:
    for key in keys:
        if key not in entry or entry[key] is None:
            continue
        val = entry[key]
        if not isinstance(val, str):
            msg = f"{item_label}: '{key}' must be a string."
            raise ValueError(msg)
        stripped = val.strip()
        if not stripped:
            msg = f"{item_label}: '{key}' must not be blank."
            raise ValueError(msg)
        return stripped
    return None


def _optional_str_tuple(
    entry: dict[str, Any],
    *keys: str,
    item_label: str,
    base_dir: Path | None = None,
    resolve_local_files: bool = False,
) -> tuple[str, ...]:
    for key in keys:
        if key not in entry or entry[key] is None:
            continue
        raw = entry[key]
        if not isinstance(raw, list):
            msg = f"{item_label}: '{key}' must be a list of strings."
            raise ValueError(msg)
        out: list[str] = []
        for elem in cast("list[Any]", raw):
            if not isinstance(elem, str) or not elem.strip():
                msg = f"{item_label}: every value in '{key}' must be a non-blank string."
                raise ValueError(msg)
            val = elem.strip()
            if resolve_local_files and base_dir is not None and not is_media_uuid(val):
                candidate = Path(val)
                if not candidate.is_absolute() and not candidate.exists():
                    rel = base_dir / candidate
                    if rel.is_file():
                        val = str(rel)
            out.append(val)
        return tuple(out)
    return ()


def _parse_single_manifest_entry(
    entry: object,
    idx: int,
    *,
    seen_ids: set[str],
    base_dir: Path | None,
) -> AgentBatchItem:
    label = f"item #{idx}"
    if not isinstance(entry, dict):
        msg = f"{label} must be a JSON object / TOML table."
        raise ValueError(msg)
    row = cast("dict[str, Any]", entry)

    raw_id = row.get("id")
    if raw_id is None:
        item_id = f"item-{idx:02d}"
    elif isinstance(raw_id, str) and raw_id.strip():
        item_id = raw_id.strip()
    else:
        msg = f"{label}: 'id' must be a non-blank string."
        raise ValueError(msg)
    if item_id in seen_ids:
        msg = f"Duplicate batch item id: {item_id!r}."
        raise ValueError(msg)
    seen_ids.add(item_id)

    raw_prompt = row.get("prompt")
    if not isinstance(raw_prompt, str) or not raw_prompt.strip():
        msg = f"Item {item_id!r}: 'prompt' is required and must be a non-blank string."
        raise ValueError(msg)

    raw_filename = _optional_str(row, "filename", item_label=f"Item {item_id!r}")
    safe_filename = sanitize_filename_stem(raw_filename) if raw_filename is not None else None
    return AgentBatchItem(
        id=item_id,
        prompt=raw_prompt.strip(),
        name=_optional_str(row, "name", item_label=f"Item {item_id!r}"),
        filename=safe_filename,
        aspect_ratio=_optional_str(row, "aspect_ratio", "aspect", item_label=f"Item {item_id!r}"),
        model=_optional_str(row, "model", item_label=f"Item {item_id!r}"),
        refs=_optional_str_tuple(
            row,
            "refs",
            "ref",
            item_label=f"Item {item_id!r}",
            base_dir=base_dir,
            resolve_local_files=True,
        ),
        characters=_optional_str_tuple(
            row, "characters", "character", item_label=f"Item {item_id!r}"
        ),
        collection=_optional_str(row, "collection", item_label=f"Item {item_id!r}"),
    )


def _extract_raw_entries(data: object, *, source_name: str) -> list[Any]:
    if isinstance(data, list):
        return cast("list[Any]", data)
    if isinstance(data, dict):
        mapping = cast("dict[str, Any]", data)
        for key in ("items", "item"):
            val = mapping.get(key)
            if isinstance(val, list):
                return cast("list[Any]", val)
    msg = (
        f"{source_name} must contain a JSON list, a JSON {{'items': [...]}} object, "
        "or TOML [[item]] tables."
    )
    raise ValueError(msg)


# This is made by Lumen.
def load_batch_manifest(path: Path) -> tuple[AgentBatchItem, ...]:
    """Load and validate a JSON or TOML batch manifest into :class:`AgentBatchItem` rows."""
    try:
        raw_bytes = path.read_bytes()
    except OSError as exc:
        msg = f"Could not read manifest {path.name}: {exc}"
        raise ValueError(msg) from exc

    try:
        data: Any = (
            json.loads(raw_bytes.decode("utf-8"))
            if path.suffix.lower() == ".json"
            else tomllib.loads(raw_bytes.decode("utf-8"))
        )
    except (json.JSONDecodeError, tomllib.TOMLDecodeError, UnicodeDecodeError) as exc:
        msg = f"Could not parse {path.name}: {exc}"
        raise ValueError(msg) from exc

    entries = _extract_raw_entries(data, source_name=path.name)
    if not entries:
        msg = f"Manifest {path.name} contains no items."
        raise ValueError(msg)

    seen_ids: set[str] = set()
    items = tuple(
        _parse_single_manifest_entry(
            entry, idx, seen_ids=seen_ids, base_dir=path.expanduser().resolve().parent
        )
        for idx, entry in enumerate(entries, start=1)
    )
    return items


# This is made by Lumen.
def build_items_from_prompts(prompts: Sequence[str]) -> tuple[AgentBatchItem, ...]:
    """Build validated :class:`AgentBatchItem` rows from repeatable CLI ``--prompt`` values."""
    if not prompts:
        msg = "Provide --file <manifest> or at least one --prompt."
        raise ValueError(msg)
    items: list[AgentBatchItem] = []
    for idx, raw in enumerate(prompts, start=1):
        cleaned = raw.strip()
        if not cleaned:
            msg = f"--prompt #{idx} must not be empty or blank."
            raise ValueError(msg)
        items.append(AgentBatchItem(id=f"item-{idx:02d}", prompt=cleaned))
    return tuple(items)


# ---------------------------------------------------------------------------
# Pure mode selection, chunking & structured prompt builders
# ---------------------------------------------------------------------------


def _dedupe_strs(values: Sequence[str]) -> tuple[str, ...]:
    seen: set[str] = set()
    out: list[str] = []
    for val in values:
        cleaned = val.strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            out.append(cleaned)
    return tuple(out)


def _item_effective_bindings(
    item: AgentBatchItem,
    *,
    shared_refs: Sequence[str],
    shared_characters: Sequence[str],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    return (
        _dedupe_strs((*shared_refs, *item.refs)),
        _dedupe_strs((*shared_characters, *item.characters)),
    )


def _all_items_share_bindings(
    items: Sequence[AgentBatchItem],
    *,
    shared_refs: Sequence[str],
    shared_characters: Sequence[str],
) -> bool:
    if not items:
        return True
    first = _item_effective_bindings(
        items[0], shared_refs=shared_refs, shared_characters=shared_characters
    )
    return all(
        _item_effective_bindings(item, shared_refs=shared_refs, shared_characters=shared_characters)
        == first
        for item in items[1:]
    )


def _pool_chunk_bindings(
    chunk: Sequence[AgentBatchItem],
    *,
    shared_refs: Sequence[str],
    shared_characters: Sequence[str],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Compute deduplicated union of refs (<= MAX_TURN_REFS) and characters for one chunk."""
    all_refs: list[str] = list(shared_refs)
    all_chars: list[str] = list(shared_characters)
    for item in chunk:
        all_refs.extend(item.refs)
        all_chars.extend(item.characters)
    pooled_refs = _dedupe_strs(all_refs)
    pooled_chars = _dedupe_strs(all_chars)
    if len(pooled_refs) > MAX_TURN_REFS:
        msg = (
            f"Chunk requires {len(pooled_refs)} unique refs, exceeding Flow's "
            f"{MAX_TURN_REFS}-ref per-turn ceiling."
        )
        raise ValueError(msg)
    return pooled_refs, pooled_chars


def _bind_item_prompt_for_pool(
    prompt: str,
    *,
    local_refs: Sequence[str],
    pooled_refs: Sequence[str],
) -> str:
    """Bind one item's prompt to its exact subset of ``{refM}`` indices inside ``pooled_refs``."""
    if not local_refs or tuple(local_refs) == tuple(pooled_refs):
        return prompt
    index_by_ref = {ref: idx for idx, ref in enumerate(pooled_refs, start=1)}
    mapped = [index_by_ref[ref] for ref in local_refs if ref in index_by_ref]
    if not mapped:
        return prompt
    bindings = ", ".join(f"image {k}={{ref{m}}}" for k, m in enumerate(mapped, start=1))
    if _POOL_REF_TOKEN_RE.search(prompt):

        def _remap(match: re.Match[str]) -> str:
            digits = match.group(1)
            if digits is None:
                return match.group(0)
            local_idx = 1 if not digits else int(digits)
            if 1 <= local_idx <= len(mapped):
                return f"{{ref{mapped[local_idx - 1]}}}"
            return match.group(0)

        remapped = _POOL_REF_TOKEN_RE.sub(_remap, prompt)
        marker = "[Use ONLY these attached references in order:"
        if _PROSE_IMAGE_INDEX_RE.search(remapped) and marker not in remapped:
            return f"{marker} {bindings}] {remapped}"
        return remapped
    return f"[Use ONLY these attached references in order: {bindings}] {prompt}"


# This is made by Lumen.
def _validate_pooled_chunks(
    items: Sequence[AgentBatchItem],
    *,
    shared_refs: Sequence[str],
    shared_characters: Sequence[str],
    chunk_size: int,
) -> None:
    bounded = max(1, min(MAX_CHUNK_SIZE, chunk_size))
    for _, chunk in chunk_items(items, chunk_size=bounded):
        _pool_chunk_bindings(chunk, shared_refs=shared_refs, shared_characters=shared_characters)


# This is made by Lumen.
def _validate_single_turn_mode(
    items: Sequence[AgentBatchItem],
    *,
    separate_threads: bool,
    shared_refs: Sequence[str],
    shared_characters: Sequence[str],
    pool_refs: bool,
    chunk_size: int,
) -> ResolvedBatchMode:
    if separate_threads:
        msg = "--separate-threads is only valid with --mode per-item or --mode auto."
        raise ValueError(msg)
    if pool_refs:
        _validate_pooled_chunks(
            items,
            shared_refs=shared_refs,
            shared_characters=shared_characters,
            chunk_size=chunk_size,
        )
        return "single-turn"
    if not _all_items_share_bindings(
        items, shared_refs=shared_refs, shared_characters=shared_characters
    ):
        msg = (
            "Items have differing per-item refs or characters; "
            "use --mode per-item, --mode auto, or --pool-refs."
        )
        raise ValueError(msg)
    return "single-turn"


# This is made by Lumen.
def resolve_batch_mode(
    items: Sequence[AgentBatchItem],
    *,
    mode: AgentBatchMode,
    separate_threads: bool = False,
    shared_refs: Sequence[str] = (),
    shared_characters: Sequence[str] = (),
    pool_refs: bool = False,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> ResolvedBatchMode:
    """Resolve ``auto|single-turn|per-item`` into the concrete execution strategy."""
    if mode == "single-turn":
        return _validate_single_turn_mode(
            items,
            separate_threads=separate_threads,
            shared_refs=shared_refs,
            shared_characters=shared_characters,
            pool_refs=pool_refs,
            chunk_size=chunk_size,
        )
    if mode == "per-item" or separate_threads or len(items) <= 1:
        return "per-item"
    if pool_refs:
        try:
            _validate_pooled_chunks(
                items,
                shared_refs=shared_refs,
                shared_characters=shared_characters,
                chunk_size=chunk_size,
            )
            return "single-turn"
        except ValueError:
            return "per-item"
    shared = _all_items_share_bindings(
        items, shared_refs=shared_refs, shared_characters=shared_characters
    )
    return "single-turn" if shared else "per-item"


# This is made by Lumen.
def chunk_items(
    items: Sequence[AgentBatchItem],
    *,
    chunk_size: int,
) -> list[tuple[int, tuple[AgentBatchItem, ...]]]:
    """Slice ``items`` into ``(start_index, chunk)`` tuples of size ``chunk_size``."""
    if chunk_size < MIN_CHUNK_SIZE or chunk_size > MAX_CHUNK_SIZE:
        msg = f"--chunk-size must be between {MIN_CHUNK_SIZE} and {MAX_CHUNK_SIZE}."
        raise ValueError(msg)
    return [
        (offset, tuple(items[offset : offset + chunk_size]))
        for offset in range(0, len(items), chunk_size)
    ]


# This is made by Lumen.
def build_chunk_prompt(
    items: Sequence[AgentBatchItem],
    *,
    default_model: str = DEFAULT_BATCH_MODEL,
    default_aspect: str | None = None,
    shared_refs: Sequence[str] = (),
    pooled_refs: Sequence[str] = (),
) -> str:
    """Build a structured Flow Agent prompt requesting exactly ``N`` distinct images."""
    count = len(items)
    default_label = _resolve_agent_model_label(default_model)
    models = [
        _resolve_agent_model_label(item.model) if item.model else default_label for item in items
    ]
    aspects = [item.aspect_ratio or default_aspect for item in items]
    common_model = models[0] if len(set(models)) == 1 else default_label
    common_aspect = aspects[0] if len(set(aspects)) == 1 else default_aspect

    header_parts = [
        f"Generate exactly {count} separate, distinct images "
        f"(1 image for each numbered prompt below, {count} images total; "
        "do not combine them into one image and do not create extra variations).",
        f'Use image model "{common_model}"'
        + (f" and aspect ratio {common_aspect}" if common_aspect else "")
        + ". Generate images only (no videos).",
    ]
    lines: list[str] = [" ".join(header_parts), ""]
    for idx, item in enumerate(items, start=1):
        item_model = _resolve_agent_model_label(item.model) if item.model else default_label
        item_aspect = item.aspect_ratio or default_aspect
        overrides: list[str] = []
        if item_model != common_model:
            overrides.append(f"model: {item_model}")
        if item_aspect and item_aspect != common_aspect:
            overrides.append(f"aspect ratio: {item_aspect}")
        suffix = f" ({', '.join(overrides)})" if overrides else ""
        item_prompt = item.prompt
        if pooled_refs:
            local_refs = _dedupe_strs((*shared_refs, *item.refs))
            item_prompt = _bind_item_prompt_for_pool(
                item_prompt, local_refs=local_refs, pooled_refs=pooled_refs
            )
        lines.append(f"{idx}. {item_prompt}{suffix}")
    return "\n".join(lines)


# This is made by Lumen.
def build_per_item_prompt(
    item: AgentBatchItem,
    *,
    default_model: str = DEFAULT_BATCH_MODEL,
    default_aspect: str | None = None,
) -> str:
    """Build a single-item Flow Agent prompt preserving ``{ref}`` and ``@Character`` mentions."""
    model = _resolve_agent_model_label(item.model or default_model)
    aspect = item.aspect_ratio or default_aspect
    aspect_clause = f" in aspect ratio {aspect}" if aspect else ""
    return (
        f'Generate 1 image using image model "{model}"{aspect_clause} '
        f"(image only, no video, no extra variations):\n{item.prompt}"
    )


# ---------------------------------------------------------------------------
# Pure deterministic prompt-to-output optimal 1-to-1 bipartite matcher
# ---------------------------------------------------------------------------


def _normalize_text(text: str) -> str:
    return " ".join(text.lower().split())


def _content_tokens(text: str) -> set[str]:
    all_tokens = set(_TOKEN_RE.findall(text.lower()))
    filtered = all_tokens - _STOPWORDS
    return filtered or all_tokens


# This is made by Lumen.
def compute_prompt_similarity(item_prompt: str, output_prompt: str | None) -> tuple[float, bool]:
    """Score lexical similarity between a manifest prompt and Flow's generated prompt.

    Returns ``(score, is_exact)`` with ``score`` in ``[0.0, 1.0]``.
    """
    norm_item = _normalize_text(item_prompt)
    norm_out = _normalize_text(output_prompt or "")
    if not norm_item or not norm_out:
        return 0.0, False
    if norm_item == norm_out:
        return 1.0, True

    item_toks = _content_tokens(norm_item)
    out_toks = _content_tokens(norm_out)
    union = item_toks | out_toks
    if not union:
        return 0.0, False
    overlap = len(item_toks & out_toks)
    jaccard = overlap / len(union)
    recall = overlap / len(item_toks) if item_toks else 0.0
    score = 0.45 * jaccard + 0.55 * recall
    if norm_item in norm_out or norm_out in norm_item:
        score = max(score, 0.9)
    return min(0.99, round(score, 6)), False


def _hungarian_find_next_col(
    cost_row: list[float],
    u_row: float,
    v: list[float],
    minv: list[float],
    way: list[int],
    used: list[bool],
    j0: int,
) -> tuple[float, int]:
    delta = float("inf")
    j1 = 0
    for col in range(1, len(cost_row) + 1):
        if used[col]:
            continue
        cur = cost_row[col - 1] - u_row - v[col]
        if cur < minv[col]:
            minv[col] = cur
            way[col] = j0
        if minv[col] < delta:
            delta = minv[col]
            j1 = col
    return delta, j1


def _hungarian_augment_row(
    cost: list[list[float]],
    row: int,
    u: list[float],
    v: list[float],
    p: list[int],
    way: list[int],
) -> None:
    n_cols = len(cost[0])
    p[0] = row
    j0 = 0
    minv = [float("inf")] * (n_cols + 1)
    used = [False] * (n_cols + 1)
    while True:
        used[j0] = True
        i0 = p[j0]
        delta, j1 = _hungarian_find_next_col(cost[i0 - 1], u[i0], v, minv, way, used, j0)
        for col in range(n_cols + 1):
            if used[col]:
                u[p[col]] += delta
                v[col] -= delta
            else:
                minv[col] -= delta
        j0 = j1
        if p[j0] == 0:
            break
    while j0 != 0:
        j1 = way[j0]
        p[j0] = p[j1]
        j0 = j1


def _hungarian_min_cost(cost: list[list[float]]) -> list[int]:
    """Exact Kuhn-Munkres assignment minimizing sum of costs for ``rows <= cols``."""
    n_rows = len(cost)
    n_cols = len(cost[0])
    u = [0.0] * (n_rows + 1)
    v = [0.0] * (n_cols + 1)
    p = [0] * (n_cols + 1)
    way = [0] * (n_cols + 1)
    for row in range(1, n_rows + 1):
        _hungarian_augment_row(cost, row, u, v, p, way)
    assignment = [-1] * n_rows
    for col in range(1, n_cols + 1):
        if p[col] > 0:
            assignment[p[col] - 1] = col - 1
    return assignment


def _optimal_pairs(
    scores: list[list[float]],
    n_items: int,
    n_outputs: int,
) -> list[tuple[int, int]]:
    # Weight dominates on prompt similarity; small penalties break exact ties by order.
    if n_items <= n_outputs:
        cost = [
            [-scores[i][j] + 1e-6 * abs(i - j) + 1e-9 * j for j in range(n_outputs)]
            for i in range(n_items)
        ]
        assigned = _hungarian_min_cost(cost)
        return [(i, assigned[i]) for i in range(n_items) if assigned[i] >= 0]
    cost_t = [
        [-scores[i][j] + 1e-6 * abs(i - j) + 1e-9 * i for i in range(n_items)]
        for j in range(n_outputs)
    ]
    assigned_t = _hungarian_min_cost(cost_t)
    return [(assigned_t[j], j) for j in range(n_outputs) if assigned_t[j] >= 0]


def _is_pair_rejected(
    scores: list[list[float]],
    item_idx: int,
    out_idx: int,
    *,
    n_items: int,
    has_out_prompt: bool,
) -> bool:
    if n_items <= 1 or not has_out_prompt:
        return False
    score = scores[item_idx][out_idx]
    if score < 0.18:
        return True
    if score < 0.50:
        best_other = max(
            (scores[k][out_idx] for k in range(n_items) if k != item_idx),
            default=0.0,
        )
        if best_other - score >= 0.25:
            return True
    return False


# This is made by Lumen.
def match_outputs_to_items(
    items: Sequence[AgentBatchItem],
    outputs: Sequence[lumen_agent_threads.AgentGeneratedOutput],
) -> tuple[
    dict[int, tuple[lumen_agent_threads.AgentGeneratedOutput, float, MatchMethod]],
    tuple[lumen_agent_threads.AgentGeneratedOutput, ...],
]:
    """Perform deterministic optimal 1-to-1 matching between batch items and generated outputs."""
    if not items or not outputs:
        return {}, tuple(outputs)

    n_items = len(items)
    n_outputs = len(outputs)
    scores: list[list[float]] = []
    exacts: list[list[bool]] = []
    for item in items:
        row_scores: list[float] = []
        row_exact: list[bool] = []
        for out in outputs:
            sc, is_ex = compute_prompt_similarity(item.prompt, out.prompt)
            row_scores.append(sc)
            row_exact.append(is_ex)
        scores.append(row_scores)
        exacts.append(row_exact)

    pairs = _optimal_pairs(scores, n_items, n_outputs)
    matched: dict[int, tuple[lumen_agent_threads.AgentGeneratedOutput, float, MatchMethod]] = {}
    used_outputs: set[int] = set()
    for item_idx, out_idx in pairs:
        has_prompt = bool((outputs[out_idx].prompt or "").strip())
        if _is_pair_rejected(scores, item_idx, out_idx, n_items=n_items, has_out_prompt=has_prompt):
            continue
        used_outputs.add(out_idx)
        score = scores[item_idx][out_idx]
        if exacts[item_idx][out_idx]:
            method: MatchMethod = "exact"
        elif score > 0.0:
            method = "prompt_similarity"
        elif n_items == 1 and n_outputs == 1:
            method = "single_item"
        else:
            method = "positional"
        matched[item_idx] = (outputs[out_idx], round(score, 4), method)

    unmatched = tuple(out for idx, out in enumerate(outputs) if idx not in used_outputs)
    return matched, unmatched


# ---------------------------------------------------------------------------
# Turn output extraction & post-batch housekeeping helpers
# ---------------------------------------------------------------------------


def _extract_turn_image_outputs(
    turn_result: lumen_agent_chat.AgentSayResult,
    *,
    seen_media_ids: set[str],
) -> tuple[lumen_agent_threads.AgentGeneratedOutput, ...]:
    added_by_id = {m.media_id: m for m in turn_result.workspace_diff.added_media}
    collected: list[lumen_agent_threads.AgentGeneratedOutput] = []
    local_seen: set[str] = set()

    for out in turn_result.outputs:
        key = out.media_id
        if key and (key in seen_media_ids or key in local_seen):
            continue
        added = added_by_id.get(key)
        mtype = (
            out.media_type if out.media_type != "unknown" else (added.media_type if added else "")
        )
        if mtype != "image" or out.status not in ("success", "failed"):
            continue
        if key:
            local_seen.add(key)
        prompt_text = out.prompt or (added.prompt_excerpt if added else None)
        collected.append(
            lumen_agent_threads.AgentGeneratedOutput(
                media_id=out.media_id,
                workflow_id=out.workflow_id or (added.workflow_id if added else None),
                media_type="image",
                status=out.status,
                aspect_ratio=out.aspect_ratio,
                model=_clean_opt(out.model),
                model_key=out.model_key,
                prompt=_clean_opt(prompt_text),
                reference_media_ids=out.reference_media_ids,
                reference_character_ids=out.reference_character_ids,
                error_message=_clean_opt(out.error_message),
            )
        )

    for item in turn_result.workspace_diff.added_media:
        if (
            item.media_type != "image"
            or item.media_id in seen_media_ids
            or item.media_id in local_seen
        ):
            continue
        local_seen.add(item.media_id)
        collected.append(
            lumen_agent_threads.AgentGeneratedOutput(
                media_id=item.media_id,
                workflow_id=item.workflow_id,
                media_type="image",
                status="success",
                prompt=_clean_opt(item.prompt_excerpt or item.title or None),
            )
        )

    seen_media_ids.update(local_seen)
    return tuple(collected)


def _unique_download_stem(item: AgentBatchItem, used_stems: set[str]) -> str:
    base = sanitize_filename_stem(item.filename or item.id)
    candidate = base
    suffix = 2
    while candidate.lower() in used_stems:
        candidate = f"{base[: _MAX_STEM_LEN - 6]}-{suffix}"
        suffix += 1
    used_stems.add(candidate.lower())
    return candidate


async def _download_matched_items(
    profile_dir: Path,
    request: AgentBatchRequest,
    results: list[AgentBatchItemResult],
    *,
    settings: Settings,
    active_page: Any | None = None,
) -> None:
    if request.out_dir is None:
        return
    target_dir = request.out_dir.expanduser()
    target_dir.mkdir(parents=True, exist_ok=True)
    used_stems: set[str] = set()
    for idx, res in enumerate(results):
        if res.status != "matched" or not res.media_id:
            continue
        stem = _unique_download_stem(request.items[idx], used_stems)
        dest_hint = target_dir / stem
        if dest_hint.resolve().parent != target_dir.resolve():
            raise ConfigurationError(
                detail=f"Refusing unsafe output path for item {res.item_id!r}."
            )
        dl = await lumen_media.download_remote_media(
            profile_dir,
            res.media_id,
            request.project_id,
            out=dest_hint,
            settings=settings,
            active_page=active_page,
        )
        results[idx] = replace(
            res,
            workflow_id=res.workflow_id or dl.workflow_id,
            downloaded_path=dl.path,
        )


async def _rename_matched_items(
    profile_dir: Path,
    request: AgentBatchRequest,
    results: list[AgentBatchItemResult],
    *,
    settings: Settings,
    active_page: Any | None = None,
) -> None:
    if not request.rename_outputs:
        return
    for idx, res in enumerate(results):
        if res.status != "matched" or not res.media_id:
            continue
        item = request.items[idx]
        target_title = item.name or item.id
        updated = await lumen_media.rename_remote_media(
            profile_dir,
            res.media_id,
            request.project_id,
            target_title,
            settings=settings,
            active_page=active_page,
        )
        results[idx] = replace(
            res,
            workflow_id=res.workflow_id or updated.workflow_id,
            renamed_title=updated.title or target_title,
        )


def _find_existing_collection(
    collections: Sequence[lumen_collections.RemoteCollection],
    ref: str,
    *,
    project_id: str,
) -> lumen_collections.RemoteCollection | None:
    needle = ref.strip()
    low = needle.lower()
    for col in collections:
        if col.collection_id.lower() == low:
            return col
    exact = [col for col in collections if col.name.strip() == needle]
    if len(exact) == 1:
        return exact[0]
    if len(exact) > 1:
        ids = ", ".join(c.collection_id for c in exact)
        raise FlowApiError(
            f"Ambiguous collection name {needle!r} in project {project_id!r} ({ids}).",
            status=400,
            route=f"batchexecute:{lumen_collections.PROJECT_READ_RPC}",
            charged="no",
        )
    ci = [col for col in collections if col.name.strip().lower() == low]
    if len(ci) == 1:
        return ci[0]
    if len(ci) > 1:
        ids = ", ".join(c.collection_id for c in ci)
        raise FlowApiError(
            f"Ambiguous collection name {needle!r} in project {project_id!r} ({ids}).",
            status=400,
            route=f"batchexecute:{lumen_collections.PROJECT_READ_RPC}",
            charged="no",
        )
    return None


async def _organize_matched_items(
    profile_dir: Path,
    request: AgentBatchRequest,
    results: list[AgentBatchItemResult],
    *,
    settings: Settings,
    active_page: Any | None = None,
) -> None:
    grouped: dict[str, list[int]] = {}
    for idx, res in enumerate(results):
        if res.status != "matched" or not res.media_id:
            continue
        col_ref = request.items[idx].collection or request.collection
        if col_ref and col_ref.strip():
            grouped.setdefault(col_ref.strip(), []).append(idx)
    if not grouped:
        return

    known = list(
        await lumen_collections.list_remote_collections(
            profile_dir,
            request.project_id,
            settings=settings,
            active_page=active_page,
        )
    )
    for col_ref, indices in grouped.items():
        media_ids = [mid for i in indices if (mid := results[i].media_id) is not None]
        existing = _find_existing_collection(known, col_ref, project_id=request.project_id)
        if existing is not None:
            moved = await lumen_collections.add_items_to_collection(
                profile_dir,
                existing.collection_id,
                media_ids,
                request.project_id,
                settings=settings,
                active_page=active_page,
            )
            col_id, col_name = moved.collection_id, moved.name
        else:
            if is_media_uuid(col_ref):
                raise FlowApiError(
                    f"Collection {col_ref!r} not found in project {request.project_id!r}.",
                    status=404,
                    code=5,
                    route=f"batchexecute:{lumen_collections.PROJECT_READ_RPC}",
                    charged="no",
                )
            created = await lumen_collections.create_remote_collection(
                profile_dir,
                request.project_id,
                col_ref,
                item_ids=media_ids,
                settings=settings,
                active_page=active_page,
            )
            known.append(created)
            col_id, col_name = created.collection_id, created.name
        for i in indices:
            results[i] = replace(results[i], collection_id=col_id, collection_name=col_name)


async def _trash_unmatched_outputs(
    request: AgentBatchRequest,
    unmatched_outputs: Sequence[lumen_agent_threads.AgentGeneratedOutput],
    *,
    active_client: FlowApiClient | None = None,
) -> tuple[str, ...]:
    if not request.trash_unmatched or not unmatched_outputs:
        return ()
    trashed: list[str] = []
    use_active = (
        active_client is not None
        and callable(getattr(active_client, "trash_media", None))
        and media_trash.trash_media_service is _DEFAULT_TRASH_MEDIA_SERVICE
    )
    for out in unmatched_outputs:
        target = out.workflow_id or out.media_id
        if use_active:
            assert active_client is not None
            await active_client.trash_media(target, request.project_id)
        else:
            await media_trash.trash_media_service(
                target,
                profile=request.profile_name,
                project_id=request.project_id,
                route="agent.batch.trash_unmatched",
            )
        trashed.append(out.media_id)
    return tuple(trashed)


def _build_item_result_from_match(
    item: AgentBatchItem,
    turn_res: lumen_agent_chat.AgentSayResult,
    out: lumen_agent_threads.AgentGeneratedOutput,
    score: float,
    method: MatchMethod,
) -> AgentBatchItemResult:
    return AgentBatchItemResult(
        item_id=item.id,
        prompt=item.prompt,
        status="matched",
        thread_id=turn_res.thread_id,
        turn_id=turn_res.turn_id,
        media_id=out.media_id,
        workflow_id=out.workflow_id,
        media_type=out.media_type,
        aspect_ratio=out.aspect_ratio,
        model=out.model or out.model_key,
        generated_prompt=out.prompt,
        match_score=score,
        match_method=method,
    )


def _record_chunk_outcomes(
    chunk: Sequence[AgentBatchItem],
    offset: int,
    turn_res: lumen_agent_chat.AgentSayResult,
    matched: dict[int, tuple[lumen_agent_threads.AgentGeneratedOutput, float, MatchMethod]],
    failed_matched: dict[int, lumen_agent_threads.AgentGeneratedOutput],
    results: list[AgentBatchItemResult],
) -> None:
    for local_idx, item in enumerate(chunk):
        global_idx = offset + local_idx
        if local_idx in matched:
            out, score, method = matched[local_idx]
            results[global_idx] = _build_item_result_from_match(item, turn_res, out, score, method)
        elif local_idx in failed_matched:
            fout = failed_matched[local_idx]
            results[global_idx] = AgentBatchItemResult(
                item_id=item.id,
                prompt=item.prompt,
                status="failed",
                thread_id=turn_res.thread_id,
                turn_id=turn_res.turn_id,
                media_id=fout.media_id or None,
                workflow_id=fout.workflow_id,
                media_type=fout.media_type,
                generated_prompt=fout.prompt,
                error=(
                    _clean_opt(fout.error_message) or "Generation failed or was filtered by Flow."
                ),
            )
        elif turn_res.status == "awaiting_approval":
            results[global_idx] = AgentBatchItemResult(
                item_id=item.id,
                prompt=item.prompt,
                status="awaiting_approval",
                thread_id=turn_res.thread_id,
                turn_id=turn_res.turn_id,
                error="Halted: Flow Agent requested credit approval.",
            )
        elif turn_res.status in ("error", "cancelled"):
            results[global_idx] = AgentBatchItemResult(
                item_id=item.id,
                prompt=item.prompt,
                status="failed",
                thread_id=turn_res.thread_id,
                turn_id=turn_res.turn_id,
                error=f"Agent turn {turn_res.status} ({turn_res.turn_state}).",
            )
        else:
            results[global_idx] = AgentBatchItemResult(
                item_id=item.id,
                prompt=item.prompt,
                status="unmatched",
                thread_id=turn_res.thread_id,
                turn_id=turn_res.turn_id,
                error="No matching image output returned by Flow Agent.",
            )


def _compute_summary_and_status(
    results: Sequence[AgentBatchItemResult],
    unmatched_outputs: Sequence[lumen_agent_threads.AgentGeneratedOutput],
    trashed_unmatched_ids: Sequence[str],
    pending_permissions: Sequence[lumen_agent_threads.AgentPermissionRequest],
) -> tuple[AgentBatchStatus, AgentBatchSummary]:
    matched_n = sum(1 for r in results if r.status == "matched")
    unmatched_n = sum(1 for r in results if r.status == "unmatched")
    failed_n = sum(1 for r in results if r.status == "failed")
    awaiting_n = sum(1 for r in results if r.status == "awaiting_approval")
    skipped_n = sum(1 for r in results if r.status == "skipped")
    summary = AgentBatchSummary(
        total=len(results),
        matched=matched_n,
        unmatched_items=unmatched_n,
        failed=failed_n,
        awaiting_approval=awaiting_n,
        skipped=skipped_n,
        downloaded=sum(1 for r in results if r.downloaded_path is not None),
        renamed=sum(1 for r in results if r.renamed_title is not None),
        organized=sum(1 for r in results if r.collection_id is not None),
        unmatched_outputs=len(unmatched_outputs),
        trashed_unmatched=len(trashed_unmatched_ids),
    )
    if pending_permissions or awaiting_n > 0:
        status: AgentBatchStatus = "awaiting_approval"
    elif matched_n == len(results) and results:
        status = "completed"
    elif matched_n > 0:
        status = "partial"
    else:
        status = "failed"
    return status, summary


def _build_turn_plan(
    request: AgentBatchRequest,
    resolved_mode: ResolvedBatchMode,
) -> list[tuple[int, tuple[AgentBatchItem, ...], str, tuple[str, ...], tuple[str, ...]]]:
    if resolved_mode == "single-turn":
        plan: list[
            tuple[int, tuple[AgentBatchItem, ...], str, tuple[str, ...], tuple[str, ...]]
        ] = []
        for offset, chunk in chunk_items(request.items, chunk_size=request.chunk_size):
            if request.pool_refs:
                chunk_refs, chunk_chars = _pool_chunk_bindings(
                    chunk, shared_refs=request.refs, shared_characters=request.characters
                )
                prompt = build_chunk_prompt(
                    chunk,
                    default_model=request.default_model,
                    default_aspect=request.default_aspect,
                    shared_refs=request.refs,
                    pooled_refs=chunk_refs,
                )
            else:
                chunk_refs, chunk_chars = _item_effective_bindings(
                    chunk[0],
                    shared_refs=request.refs,
                    shared_characters=request.characters,
                )
                prompt = build_chunk_prompt(
                    chunk,
                    default_model=request.default_model,
                    default_aspect=request.default_aspect,
                )
            plan.append((offset, chunk, prompt, chunk_refs, chunk_chars))
        return plan
    plan = []
    for idx, item in enumerate(request.items):
        refs, chars = _item_effective_bindings(
            item, shared_refs=request.refs, shared_characters=request.characters
        )
        prompt = build_per_item_prompt(
            item, default_model=request.default_model, default_aspect=request.default_aspect
        )
        plan.append((idx, (item,), prompt, refs, chars))
    return plan


def _collect_turn_stragglers(
    detail: lumen_agent_threads.AgentThreadDetail,
    *,
    turn_id: str | None,
    seen_media_ids: set[str],
    collected: list[lumen_agent_threads.AgentGeneratedOutput],
) -> int:
    scoped_turns = [t for t in detail.turns if turn_id and t.turn_id == turn_id] or list(
        detail.turns[-1:]
    )
    added = 0
    for turn in scoped_turns:
        for out in turn.outputs:
            if (
                out.media_type != "image"
                or out.status not in ("success", "failed")
                or (out.media_id and out.media_id in seen_media_ids)
            ):
                continue
            if out.media_id:
                seen_media_ids.add(out.media_id)
            collected.append(
                replace(
                    out,
                    model=_clean_opt(out.model),
                    prompt=_clean_opt(out.prompt),
                    error_message=_clean_opt(out.error_message),
                )
            )
            added += 1
    return added


async def _recover_thread_stragglers(
    profile_dir: Path,
    project_id: str,
    thread_id: str,
    *,
    turn_id: str | None = None,
    expected_count: int,
    existing: tuple[lumen_agent_threads.AgentGeneratedOutput, ...],
    seen_media_ids: set[str],
    settings: Settings,
    active_page: Any | None = None,
    poll_delays: tuple[float, ...] | None = None,
) -> tuple[lumen_agent_threads.AgentGeneratedOutput, ...]:
    """Re-query ``GN0Bre`` directly when WebChannel closes before async images finish."""
    delays = _STRAGGLER_POLL_DELAYS_S if poll_delays is None else poll_delays
    collected = list(existing)
    if len(collected) >= expected_count or not delays:
        return tuple(collected)
    fn = lumen_agent_threads.get_agent_thread_detail_direct
    accepts_page = "active_page" in inspect.signature(fn).parameters
    for delay_s in delays:
        if delay_s > 0:
            await asyncio.sleep(delay_s)
        try:
            if accepts_page and active_page is not None:
                detail = await fn(
                    profile_dir,
                    project_id,
                    thread_id,
                    settings=settings,
                    active_page=active_page,
                )
            else:
                detail = await fn(profile_dir, project_id, thread_id, settings=settings)
        except Exception:
            break
        added = _collect_turn_stragglers(
            detail, turn_id=turn_id, seen_media_ids=seen_media_ids, collected=collected
        )
        if len(collected) >= expected_count or (added == 0 and delay_s == delays[-1]):
            break
    return tuple(collected)


def _match_chunk_with_failures(
    chunk: Sequence[AgentBatchItem],
    turn_outputs: Sequence[lumen_agent_threads.AgentGeneratedOutput],
) -> tuple[
    dict[int, tuple[lumen_agent_threads.AgentGeneratedOutput, float, MatchMethod]],
    dict[int, lumen_agent_threads.AgentGeneratedOutput],
    tuple[lumen_agent_threads.AgentGeneratedOutput, ...],
]:
    failed_outs = [out for out in turn_outputs if out.status == "failed"]
    success_outs = [out for out in turn_outputs if out.status == "success"]
    failed_matched: dict[int, lumen_agent_threads.AgentGeneratedOutput] = {}
    if failed_outs:
        f_pairs, _ = match_outputs_to_items(chunk, failed_outs)
        for item_idx, (fout, _sc, _meth) in f_pairs.items():
            failed_matched[item_idx] = fout
    remaining_indices = [idx for idx in range(len(chunk)) if idx not in failed_matched]
    remaining_items = [chunk[idx] for idx in remaining_indices]
    rem_matched, unmatched = match_outputs_to_items(remaining_items, success_outs)
    matched: dict[int, tuple[lumen_agent_threads.AgentGeneratedOutput, float, MatchMethod]] = {
        remaining_indices[local_idx]: val for local_idx, val in rem_matched.items()
    }
    return matched, failed_matched, unmatched


# ---------------------------------------------------------------------------
# Public async orchestrator
# ---------------------------------------------------------------------------


def _validate_batch_request(request: AgentBatchRequest) -> ResolvedBatchMode:
    if not request.items:
        raise ConfigurationError(detail="Batch must contain at least one item.")
    try:
        lumen_agent_chat.validate_spend_options(
            approve_spend=request.approve_spend,
            max_credits=request.max_credits,
        )
        if request.chunk_size < MIN_CHUNK_SIZE or request.chunk_size > MAX_CHUNK_SIZE:
            msg = f"--chunk-size must be between {MIN_CHUNK_SIZE} and {MAX_CHUNK_SIZE}."
            raise ValueError(msg)
        return resolve_batch_mode(
            request.items,
            mode=request.mode,
            separate_threads=request.separate_threads,
            shared_refs=request.refs,
            shared_characters=request.characters,
            pool_refs=request.pool_refs,
            chunk_size=request.chunk_size,
        )
    except ValueError as exc:
        raise ConfigurationError(detail=str(exc)) from exc


async def _handle_turn_timeout(
    profile_dir: Path,
    request: AgentBatchRequest,
    chunk: Sequence[AgentBatchItem],
    offset: int,
    exc: TransportTimeoutError,
    results: list[AgentBatchItemResult],
    *,
    active_thread_id: str | None,
    thread_ids: list[str],
    seen_media_ids: set[str],
    settings: Settings,
    active_page: Any | None = None,
) -> tuple[str | None, list[lumen_agent_threads.AgentGeneratedOutput], str]:
    timed_out_tid = (exc.operation_id or active_thread_id or "").strip()
    if timed_out_tid and timed_out_tid not in thread_ids:
        thread_ids.append(timed_out_tid)
    recovered: tuple[lumen_agent_threads.AgentGeneratedOutput, ...] = ()
    if request.recover_stragglers and timed_out_tid:
        recovered = await _recover_thread_stragglers(
            profile_dir,
            request.project_id,
            timed_out_tid,
            turn_id=None,
            expected_count=len(chunk),
            existing=(),
            seen_media_ids=seen_media_ids,
            settings=settings,
            active_page=active_page,
            poll_delays=(0.0,),
        )
    matched, failed_matched, unmatched = _match_chunk_with_failures(chunk, recovered)
    timeout_msg = (
        _clean_opt(exc.detail) or f"Flow Agent turn timed out after {request.timeout_s:.0f}s"
    )
    stub_res = lumen_agent_chat.AgentSayResult(
        project_id=request.project_id,
        thread_id=timed_out_tid,
        turn_state="in_progress",
        status="error",
    )
    _record_chunk_outcomes(chunk, offset, stub_res, matched, failed_matched, results)
    for local_idx in range(len(chunk)):
        global_idx = offset + local_idx
        if results[global_idx].status == "failed" and not results[global_idx].media_id:
            results[global_idx] = replace(
                results[global_idx],
                thread_id=timed_out_tid or None,
                error=f"Agent turn timed out after {request.timeout_s:.0f}s: {timeout_msg}",
            )
    for rem_idx in range(offset + len(chunk), len(results)):
        if results[rem_idx].status == "skipped":
            results[rem_idx] = replace(
                results[rem_idx],
                error="Halted: prior turn timed out.",
            )
    return timed_out_tid or active_thread_id, list(unmatched), timeout_msg


async def _execute_batch_turns(
    profile_dir: Path,
    request: AgentBatchRequest,
    turn_plan: Sequence[
        tuple[int, tuple[AgentBatchItem, ...], str, tuple[str, ...], tuple[str, ...]]
    ],
    results: list[AgentBatchItemResult],
    *,
    settings: Settings,
    active_client: FlowApiClient | None,
    active_page: Any | None,
) -> tuple[
    list[str],
    list[str],
    list[lumen_agent_threads.AgentGeneratedOutput],
    list[lumen_agent_threads.AgentPermissionRequest],
    int,
    bool,
    str | None,
]:
    unmatched_all: list[lumen_agent_threads.AgentGeneratedOutput] = []
    pending_perms: list[lumen_agent_threads.AgentPermissionRequest] = []
    seen_media_ids: set[str] = set()
    thread_ids: list[str] = []
    turn_ids: list[str] = []
    active_thread_id: str | None = request.thread_id
    credits_approved_total = 0
    timed_out = False
    timeout_detail: str | None = None

    for turn_idx, (offset, chunk, prompt, refs, chars) in enumerate(turn_plan):
        if turn_idx > 0 and request.turn_delay[1] > 0:
            delay_s = random.uniform(request.turn_delay[0], request.turn_delay[1])  # noqa: S311
            if delay_s > 0:
                await asyncio.sleep(delay_s)
        remaining = max(0, request.max_credits - credits_approved_total)
        turn_approve = request.approve_spend and remaining > 0
        say_req = lumen_agent_chat.AgentSayRequest(
            prompt=prompt,
            project_id=request.project_id,
            thread_id=None if request.separate_threads else active_thread_id,
            refs=refs,
            characters=chars,
            approve_spend=turn_approve,
            max_credits=remaining if turn_approve else 0,
            timeout_s=request.timeout_s,
            expected_outputs=len(chunk),
        )
        try:
            if active_client is not None:
                turn_res = await lumen_agent_chat.say_agent(
                    profile_dir,
                    say_req,
                    settings=settings,
                    active_client=active_client,
                    active_page=active_page,
                )
            else:
                turn_res = await lumen_agent_chat.say_agent(profile_dir, say_req, settings=settings)
        except (WafRejectionError, RateLimitError) as exc:
            matched_ids = [r.media_id for r in results if r.status == "matched" and r.media_id]
            if matched_ids:
                exc.completed_media_ids = matched_ids
                exc.partial_batch_items = [r.to_dict() for r in results]  # type: ignore[attr-defined]
                exc.partial_thread_ids = list(thread_ids)  # type: ignore[attr-defined]
                exc.partial_turn_ids = list(turn_ids)  # type: ignore[attr-defined]
                exc.partial_credits_approved = credits_approved_total  # type: ignore[attr-defined]
            if active_thread_id and not exc.operation_id:
                exc.operation_id = active_thread_id
            raise
        except TransportTimeoutError as exc:
            timed_out_tid, t_unmatched, timeout_detail = await _handle_turn_timeout(
                profile_dir,
                request,
                chunk,
                offset,
                exc,
                results,
                active_thread_id=active_thread_id,
                thread_ids=thread_ids,
                seen_media_ids=seen_media_ids,
                settings=settings,
                active_page=active_page,
            )
            if not request.separate_threads:
                active_thread_id = timed_out_tid
            unmatched_all.extend(t_unmatched)
            timed_out = True
            break
        credits_approved_total += turn_res.credits_approved
        if turn_res.thread_id not in thread_ids:
            thread_ids.append(turn_res.thread_id)
        if not request.separate_threads:
            active_thread_id = turn_res.thread_id
        if turn_res.turn_id:
            turn_ids.append(turn_res.turn_id)

        turn_outputs = _extract_turn_image_outputs(turn_res, seen_media_ids=seen_media_ids)
        if (
            request.recover_stragglers
            and len(turn_outputs) < len(chunk)
            and turn_res.status == "completed"
            and turn_res.thread_id
        ):
            turn_outputs = await _recover_thread_stragglers(
                profile_dir,
                request.project_id,
                turn_res.thread_id,
                turn_id=turn_res.turn_id,
                expected_count=len(chunk),
                existing=turn_outputs,
                seen_media_ids=seen_media_ids,
                settings=settings,
                active_page=active_page,
            )
        matched, failed_matched, unmatched = _match_chunk_with_failures(chunk, turn_outputs)
        unmatched_all.extend(unmatched)
        _record_chunk_outcomes(chunk, offset, turn_res, matched, failed_matched, results)

        if turn_res.status == "awaiting_approval":
            pending_perms.extend(turn_res.pending_permissions)
            break
    return (
        thread_ids,
        turn_ids,
        unmatched_all,
        pending_perms,
        credits_approved_total,
        timed_out,
        timeout_detail,
    )


# This is made by Lumen.
async def run_agent_batch(
    profile_dir: Path,
    request: AgentBatchRequest,
    *,
    settings: Settings | None = None,
) -> AgentBatchResult:
    """Execute a multi-image Flow Agent batch workflow with matching and housekeeping."""
    resolved_mode = _validate_batch_request(request)
    resolved_settings = settings or get_settings()
    turn_plan = _build_turn_plan(request, resolved_mode)

    results: list[AgentBatchItemResult] = [
        AgentBatchItemResult(
            item_id=item.id,
            prompt=item.prompt,
            status="skipped",
            error="Halted: prior turn requires credit approval.",
        )
        for item in request.items
    ]
    housekeeping_done = False
    trash_done = False
    trashed_ids: tuple[str, ...] = ()
    can_share_session = "active_client" in inspect.signature(lumen_agent_chat.say_agent).parameters
    if can_share_session and len(turn_plan) >= 1:
        async with FlowApiClient(profile_dir=profile_dir, settings=resolved_settings) as client:
            page = await client._checkout_page()  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
            try:
                (
                    thread_ids,
                    turn_ids,
                    unmatched_all,
                    pending_perms,
                    credits_approved_total,
                    timed_out,
                    timeout_detail,
                ) = await _execute_batch_turns(
                    profile_dir,
                    request,
                    turn_plan,
                    results,
                    settings=resolved_settings,
                    active_client=client,
                    active_page=page,
                )
                await _download_matched_items(
                    profile_dir, request, results, settings=resolved_settings, active_page=page
                )
                await _rename_matched_items(
                    profile_dir, request, results, settings=resolved_settings, active_page=page
                )
                await _organize_matched_items(
                    profile_dir, request, results, settings=resolved_settings, active_page=page
                )
                housekeeping_done = True
                trashed_ids = await _trash_unmatched_outputs(
                    request, unmatched_all, active_client=client
                )
                trash_done = True
            finally:
                client._checkin_page(page)  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
    else:
        (
            thread_ids,
            turn_ids,
            unmatched_all,
            pending_perms,
            credits_approved_total,
            timed_out,
            timeout_detail,
        ) = await _execute_batch_turns(
            profile_dir,
            request,
            turn_plan,
            results,
            settings=resolved_settings,
            active_client=None,
            active_page=None,
        )

    if not housekeeping_done:
        await _download_matched_items(profile_dir, request, results, settings=resolved_settings)
        await _rename_matched_items(profile_dir, request, results, settings=resolved_settings)
        await _organize_matched_items(profile_dir, request, results, settings=resolved_settings)
    if not trash_done:
        trashed_ids = await _trash_unmatched_outputs(request, unmatched_all)

    status, summary = _compute_summary_and_status(
        results, unmatched_all, trashed_ids, pending_perms
    )
    return AgentBatchResult(
        status=status,
        project_id=request.project_id,
        thread_id=thread_ids[0] if thread_ids else request.thread_id,
        thread_ids=tuple(thread_ids),
        turn_ids=tuple(turn_ids),
        mode_used=resolved_mode,
        items=tuple(results),
        unmatched_outputs=tuple(unmatched_all),
        trashed_unmatched_ids=trashed_ids,
        pending_permissions=tuple(pending_perms),
        credits_approved=credits_approved_total,
        timed_out=timed_out,
        timeout_detail=timeout_detail,
        summary=summary,
    )
