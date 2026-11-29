"""Pure DTOs, geometry, Pillow compositing, and wire builders for Lumen image editing.

# This is made by Lumen.

Split from :mod:`gflow_cli.api.transports.lumen_image_edit` so every module stays
concise, modular, and well under the repository size gate.
"""

# This is made by Lumen.
from __future__ import annotations

import base64
import io
import re
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

from gflow_cli.api.image import Aspect, Model, ThinkingLevel
from gflow_cli.api.transports.frame_builder import build_rpc_body
from gflow_cli.errors import ConfigurationError, WireFormatError

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

# This is made by Lumen.
TRANSFORM_IMAGE_RPC = "sAVZzc"
UPLOAD_IMAGE_RPC = "maseQ"
GENERATE_IMAGE_RPC = "ogiZ0b"
_CROP_TRANSFORM_KIND = 1
_IMAGE_INPUT_REFERENCE = 1
_IMAGE_INPUT_BASE_EDIT = 2
_DEFAULT_MASK_TINT = (255, 45, 85, 130)
_DEFAULT_MASK_EDGE = (255, 25, 75, 235)
_MASK_THRESHOLD = 127
_BINARY_LUT: list[int] = [255 if i > _MASK_THRESHOLD else 0 for i in range(256)]

# This is made by Lumen.
_ASPECT_WIRE: dict[Aspect, int] = {
    Aspect.SQUARE: 1,
    Aspect.PORTRAIT: 2,
    Aspect.LANDSCAPE: 3,
    Aspect.PORTRAIT_THREE_FOUR: 4,
    Aspect.LANDSCAPE_FOUR_THREE: 5,
}
_THINKING_WIRE: dict[ThinkingLevel, int] = {
    ThinkingLevel.LOW: 2,
    ThinkingLevel.MEDIUM: 3,
    ThinkingLevel.HIGH: 4,
}
_NAMED_ASPECTS: dict[str, tuple[float, float]] = {
    "1:1": (1.0, 1.0),
    "9:16": (9.0, 16.0),
    "16:9": (16.0, 9.0),
    "3:4": (3.0, 4.0),
    "4:3": (4.0, 3.0),
}
_RATIO_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*[:/xX]\s*(\d+(?:\.\d+)?)\s*$")


# ---------------------------------------------------------------------------
# DTOs (zero signed URLs / tokens / cookies exposed in serialized outputs)
# ---------------------------------------------------------------------------


# This is made by Lumen.
@dataclass(frozen=True)
class CropBox:
    """Normalized crop coordinates ``[top, left, bottom, right]`` in ``[0.0, 1.0]``."""

    top: float
    left: float
    bottom: float
    right: float

    def __post_init__(self) -> None:
        if not (0.0 <= self.top < self.bottom <= 1.0):
            msg = f"Invalid vertical crop bounds: top={self.top}, bottom={self.bottom}"
            raise ValueError(msg)
        if not (0.0 <= self.left < self.right <= 1.0):
            msg = f"Invalid horizontal crop bounds: left={self.left}, right={self.right}"
            raise ValueError(msg)

    def to_wire(self) -> list[float | int]:
        """Serialize as rounded ``[top, left, bottom, right]`` for ``sAVZzc``."""
        vals = [round(v, 6) for v in (self.top, self.left, self.bottom, self.right)]
        return [0 if v == 0 else (1 if v == 1 else v) for v in vals]


# This is made by Lumen.
@dataclass(frozen=True)
class ResolvedRemoteImage:
    """Resolved Flow image target (media + workflow metadata, zero signed URLs)."""

    media_id: str
    workflow_id: str
    project_id: str
    display_name: str
    width: int | None = None
    height: int | None = None


# This is made by Lumen.
@dataclass(frozen=True)
class CropMediaResult:
    """Decoded ``sAVZzc`` server-side crop result (signed URL stays internal)."""

    media_id: str
    workflow_id: str
    project_id: str
    width: int | None = None
    height: int | None = None
    mime_type: str | None = None
    _download_url: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize for JSON output without any signed URLs."""
        return {
            "media_id": self.media_id,
            "workflow_id": self.workflow_id,
            "project_id": self.project_id,
            "width": self.width,
            "height": self.height,
            "mime_type": self.mime_type,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class EditedImageItem:
    """One output image produced by ``gflow image edit`` (never carries signed URLs)."""

    media_id: str
    workflow_id: str
    seed: int | None = None
    width: int | None = None
    height: int | None = None
    path: Path | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize one edited image without signed download URLs."""
        return {
            "media_id": self.media_id,
            "workflow_id": self.workflow_id,
            "seed": self.seed,
            "width": self.width,
            "height": self.height,
            "path": str(self.path) if self.path is not None else None,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class ImageEditResult:
    """Top-level result DTO for ``gflow image edit`` (zero signed URLs)."""

    mode: str
    project_id: str
    source_media_id: str
    source_workflow_id: str
    model: str | None
    aspect: str | None
    images: tuple[EditedImageItem, ...]
    cropped_media_id: str | None = None
    charged: str = "no"

    def to_dict(self) -> dict[str, Any]:
        """Serialize for ``--json`` output without signed URLs."""
        return {
            "status": "ok",
            "command": "image edit",
            "mode": self.mode,
            "project_id": self.project_id,
            "source_media_id": self.source_media_id,
            "source_workflow_id": self.source_workflow_id,
            "cropped_media_id": self.cropped_media_id,
            "model": self.model,
            "aspect": self.aspect,
            "count": len(self.images),
            "images": [item.to_dict() for item in self.images],
            "charged": self.charged,
        }


# This is made by Lumen.
@dataclass(frozen=True)
class ImageEditRequest:
    """Validated parameters for :func:`edit_image`."""

    target: str
    project_id: str | None = None
    prompt: str | None = None
    mask_path: Path | None = None
    annotate_path: Path | None = None
    erase: bool = False
    crop_rect: str | None = None
    crop_aspect: str | None = None
    refs: tuple[str, ...] = ()
    characters: tuple[str, ...] = ()
    instructions: tuple[str, ...] = ()
    model: Model = Model.NARWHAL
    aspect: Aspect | None = None
    count: int = 1
    thinking_level: ThinkingLevel | None = None
    out_dir: Path | None = None
    out_file: Path | None = None


# ---------------------------------------------------------------------------
# Pure helpers: instructions, crop geometry, erase/mask prompts, wire builders
# ---------------------------------------------------------------------------


# This is made by Lumen.
def compose_prompt_with_instructions(prompt: str, instructions: Sequence[str]) -> str:
    """Fold per-call ``-i`` instructions into a prompt without mutating persistent brief cards.

    Flow's ``ogiZ0b`` RPC has no brief/instructions slot (``Kcr7Ub`` feeds Flow Agent only).
    Empty or whitespace-only instructions are ignored.
    """
    cleaned = [line.strip() for line in instructions if line and line.strip()]
    if not cleaned:
        return prompt
    if len(cleaned) == 1:
        return f"Instruction: {cleaned[0]}\n\n{prompt}"
    bullets = "\n".join(f"- {item}" for item in cleaned)
    return f"Instructions:\n{bullets}\n\n{prompt}"


# This is made by Lumen.
def parse_crop_rect(spec: str, *, width: int | None, height: int | None) -> CropBox:
    """Parse ``x,y,w,h`` (normalized ``0..1`` floats or pixels ``> 1``) into :class:`CropBox`."""
    parts = [p.strip() for p in spec.split(",")]
    if len(parts) != 4:
        msg = f"--crop must be 'x,y,w,h' (4 comma-separated numbers), got {spec!r}"
        raise ConfigurationError(msg)
    try:
        x, y, w, h = (float(p) for p in parts)
    except ValueError as exc:
        msg = f"--crop values must be numbers: {spec!r}"
        raise ConfigurationError(msg) from exc
    if w <= 0 or h <= 0 or x < 0 or y < 0:
        msg = f"--crop requires x>=0, y>=0, w>0, h>0; got {spec!r}"
        raise ConfigurationError(msg)

    is_pixels = any(v > 1.0 for v in (x, y, w, h))
    if is_pixels:
        if not width or not height or width <= 0 or height <= 0:
            msg = (
                "Pixel --crop coordinates require known image dimensions; "
                "pass normalized 0..1 coordinates instead."
            )
            raise ConfigurationError(msg)
        left, top = x / width, y / height
        right, bottom = (x + w) / width, (y + h) / height
    else:
        left, top = x, y
        right, bottom = x + w, y + h

    if right > 1.0 + 1e-6 or bottom > 1.0 + 1e-6:
        msg = f"--crop region {spec!r} exceeds image bounds"
        raise ConfigurationError(msg)
    return CropBox(
        top=max(0.0, top),
        left=max(0.0, left),
        bottom=min(1.0, bottom),
        right=min(1.0, right),
    )


# This is made by Lumen.
def crop_box_for_aspect(width: int, height: int, aspect_spec: str) -> CropBox:
    """Compute a centered :class:`CropBox` matching ``aspect_spec`` (e.g. ``16:9``, ``1:1``)."""
    if width <= 0 or height <= 0:
        msg = f"Cannot compute --crop-aspect for invalid image dimensions {width}x{height}"
        raise ConfigurationError(msg)
    cleaned = aspect_spec.strip()
    if cleaned in _NAMED_ASPECTS:
        rw, rh = _NAMED_ASPECTS[cleaned]
    else:
        match = _RATIO_RE.fullmatch(cleaned)
        if match is None:
            msg = f"Invalid --crop-aspect {aspect_spec!r}; use W:H (e.g. 16:9, 9:16, 1:1, 4:3, 3:4)"
            raise ConfigurationError(msg)
        rw, rh = float(match.group(1)), float(match.group(2))
    if rw <= 0 or rh <= 0:
        msg = f"--crop-aspect dimensions must be positive: {aspect_spec!r}"
        raise ConfigurationError(msg)

    target_ratio = rw / rh
    source_ratio = width / height
    if abs(source_ratio - target_ratio) / target_ratio < 1e-4:
        return CropBox(top=0.0, left=0.0, bottom=1.0, right=1.0)
    if source_ratio > target_ratio:
        frac = target_ratio / source_ratio
        margin = (1.0 - frac) / 2.0
        return CropBox(top=0.0, left=margin, bottom=1.0, right=1.0 - margin)
    frac = source_ratio / target_ratio
    margin = (1.0 - frac) / 2.0
    return CropBox(top=margin, left=0.0, bottom=1.0 - margin, right=1.0)


# This is made by Lumen.
def build_edit_prompt(
    prompt: str | None,
    *,
    erase: bool,
    has_mask: bool,
    has_annotate: bool,
    instructions: Sequence[str] = (),
) -> str:
    """Compose the final edit instruction prompt for erase, mask, or annotation modes."""
    clean = (prompt or "").strip()
    if erase:
        if has_mask and clean:
            base = (
                f"Remove {clean} inside the highlighted red-tinted masked region completely, "
                "remove the red highlight overlay cleanly, and seamlessly reconstruct the "
                "surrounding background."
            )
        elif has_mask:
            base = (
                "Completely erase and remove everything inside the highlighted red-tinted "
                "masked region, remove the red highlight overlay cleanly, and seamlessly "
                "reconstruct the surrounding background."
            )
        else:
            base = (
                f"Completely remove {clean} from the image and seamlessly reconstruct "
                "the natural background behind it."
            )
    elif has_mask:
        base = (
            "Apply the following edit strictly inside the highlighted red-tinted masked region "
            "and remove the red highlight overlay cleanly while keeping the rest of the image "
            f"unchanged: {clean}"
        )
    elif has_annotate:
        base = (
            "Follow the drawn annotations overlaid on the image and remove the annotation marks "
            f"cleanly in the final result: {clean}"
        )
    else:
        base = clean
    return compose_prompt_with_instructions(base, instructions)


# This is made by Lumen.
def build_crop_payload(
    media_id: str,
    crop_box: CropBox,
    *,
    request_id: str | None = None,
) -> list[Any]:
    """Build inner batchexecute JSON payload for ``sAVZzc`` (server-side image crop)."""
    return [
        _CROP_TRANSFORM_KIND,
        media_id,
        None,
        crop_box.to_wire(),
        None,
        None,
        request_id or str(uuid.uuid4()),
    ]


def _list_at(node: object, *path: int) -> Any:
    cur: Any = node
    for idx in path:
        if not isinstance(cur, list):
            return None
        items = cast("list[Any]", cur)
        if idx >= len(items):
            return None
        cur = items[idx]
    return cur


# This is made by Lumen.
def parse_crop_response(payload: object, *, fallback_project_id: str) -> CropMediaResult:
    """Decode ``sAVZzc`` reply ``[media_row, workflow_row]`` into :class:`CropMediaResult`."""
    if not isinstance(payload, list) or not payload or not isinstance(payload[0], list):
        raise WireFormatError(
            detail="batchexecute sAVZzc reply missing media row",
            route=f"batchexecute:{TRANSFORM_IMAGE_RPC}",
        )
    row = cast("list[Any]", payload[0])
    media_id = row[0] if len(row) > 0 and isinstance(row[0], str) and row[0] else None
    project_id = (
        row[1] if len(row) > 1 and isinstance(row[1], str) and row[1] else fallback_project_id
    )
    workflow_id = row[2] if len(row) > 2 and isinstance(row[2], str) and row[2] else None
    if not media_id or not workflow_id:
        raise WireFormatError(
            detail="batchexecute sAVZzc media row missing media_id or workflow_id",
            route=f"batchexecute:{TRANSFORM_IMAGE_RPC}",
        )
    raw_dims = _list_at(row, 6, 2)
    dims = cast("list[Any]", raw_dims) if isinstance(raw_dims, list) else []
    width = dims[0] if len(dims) > 0 and isinstance(dims[0], int) else None
    height = dims[1] if len(dims) > 1 and isinstance(dims[1], int) else None
    download_url = _extract_image_download_url(row)
    mime_type = _extract_image_mime(row)
    return CropMediaResult(
        media_id=media_id,
        workflow_id=workflow_id,
        project_id=project_id,
        width=width,
        height=height,
        mime_type=mime_type,
        _download_url=download_url,
    )


def _extract_image_download_url(row: list[Any]) -> str | None:
    for path in ((6, 0, 13), (6, 1, 3), (5, 10)):
        candidate = _list_at(row, *path)
        if (
            isinstance(candidate, str)
            and candidate.startswith("https://")
            and "/asb/" not in candidate
        ):
            return candidate
    return None


def _extract_image_mime(row: list[Any]) -> str | None:
    for path in ((6, 0, 18), (6, 1, 6)):
        candidate = _list_at(row, *path)
        if isinstance(candidate, str) and candidate:
            return candidate
    return None


# This is made by Lumen.
def build_studio_prompt_document(
    prompt: str,
    references: tuple[tuple[str, str], ...] = (),
    characters: tuple[tuple[str, str], ...] = (),
) -> list[object]:
    """Build ``entry[8]`` (``_.XK``) with independent chips for every ref and character."""
    items: list[object] = []
    for media_id, display_name in references:
        items.append([None, [[media_id, display_name or media_id[:8]]]])
    for entity_id, char_name in characters:
        items.append([None, [None, None, [entity_id, char_name]]])
    if items:
        items.append([f" {prompt}"])
    else:
        items.append([prompt])
    return [items]


# This is made by Lumen.
def build_ogiz0b_studio_body(
    *,
    prompt: str,
    model: str,
    project_id: str,
    recaptcha_token: str,
    at_token: str,
    batch_id: str,
    entry_seeds: tuple[int, ...],
    aspect: Aspect | None = Aspect.PORTRAIT,
    base_media_id: str | None = None,
    workflow_id: str | None = None,
    references: tuple[tuple[str, str], ...] = (),
    characters: tuple[tuple[str, str], ...] = (),
    thinking_level: ThinkingLevel | None = None,
    entry_request_ids: tuple[str, ...] | None = None,
) -> str:
    """Build ``ogiZ0b`` POST supporting base-edit images, N refs, N chars, and thinking."""
    if not entry_seeds:
        msg = "entry_seeds must name at least one image"
        raise ValueError(msg)
    if entry_request_ids is not None and len(entry_request_ids) != len(entry_seeds):
        msg = "entry_request_ids must match entry_seeds length"
        raise ValueError(msg)

    ctx: list[object] = [
        None,
        22,
        None,
        None,
        None,
        project_id,
        None,
        workflow_id,
        None,
        None,
        [recaptcha_token, 1],
    ]
    media_inputs: list[list[object]] = []
    if base_media_id is not None:
        media_inputs.append([base_media_id, None, None, None, _IMAGE_INPUT_BASE_EDIT])
    for media_id, _ in references:
        media_inputs.append([media_id, None, None, None, _IMAGE_INPUT_REFERENCE])
    media_slot: list[list[object]] | None = media_inputs or None
    entities_slot: list[list[str]] | None = [[eid] for eid, _ in characters] or None
    document = build_studio_prompt_document(prompt, references=references, characters=characters)
    aspect_wire = _ASPECT_WIRE[aspect] if aspect is not None else 0
    thinking_wire = _THINKING_WIRE[thinking_level] if thinking_level is not None else None

    entries: list[list[object]] = []
    for idx, seed in enumerate(entry_seeds):
        entry: list[object] = [
            None,
            None,
            media_slot,
            seed,
            aspect_wire,
            model,
            None,
            ctx.copy(),
            document,
            None,
            entities_slot,
            None,
        ]
        req_id = entry_request_ids[idx] if entry_request_ids is not None else None
        if workflow_id is not None or req_id is not None or thinking_wire is not None:
            entry.extend([None, req_id or str(uuid.uuid4())])
        if thinking_wire is not None:
            entry.append(thinking_wire)
        entries.append(entry)

    inner: list[object] = [None, entries, 1, ctx, [batch_id]]
    return build_rpc_body(GENERATE_IMAGE_RPC, inner, at_token)


# This is made by Lumen.
def build_hidden_maseq_body(
    *,
    project_id: str,
    recaptcha_token: str,
    at_token: str,
    image_bytes: bytes,
    mime: str,
    display_name: str,
    request_ids: tuple[str, str],
    workflow_id: str | None = None,
    is_hidden: bool = True,
) -> str:
    """Build form-encoded ``maseQ`` POST matching Flow's hidden canvas composite upload."""
    ctx: list[object] = [
        None,
        22,
        None,
        None,
        None,
        project_id,
        None,
        workflow_id,
        None,
        None,
        [recaptcha_token, 1],
    ]
    data = base64.b64encode(image_bytes).decode("ascii")
    frame: list[object] = [
        ctx,
        data,
        mime,
        True,
        None,
        None,
        None,
        is_hidden,
        display_name,
        None,
        *request_ids,
    ]
    return build_rpc_body(UPLOAD_IMAGE_RPC, frame, at_token)


# ---------------------------------------------------------------------------
# Mask & annotation canvas compositing (matches Flow's native Konva pipeline)
# ---------------------------------------------------------------------------


# This is made by Lumen.
def composite_mask_overlay(base_bytes: bytes, mask_bytes: bytes) -> tuple[bytes, int, int]:
    """Overlay a mask image onto base image bytes as a visible highlight for Flow ``ogiZ0b`` edit.

    Mask semantics:
    - If ``mask_bytes`` has partial transparency (RGBA/LA with min alpha < 255), alpha > 127 marks
      the masked region.
    - Otherwise grayscale luminance > 127 (white on black) marks the masked region.
    """
    from PIL import Image, ImageFilter  # noqa: PLC0415

    with Image.open(io.BytesIO(base_bytes)) as base_raw, Image.open(io.BytesIO(mask_bytes)) as mraw:
        base = base_raw.convert("RGBA")
        width, height = base.size
        mask_img = mraw.resize((width, height), Image.Resampling.BILINEAR)
        use_alpha = False
        if mask_img.mode in ("RGBA", "LA"):
            min_alpha = mask_img.getchannel("A").getextrema()[0]
            use_alpha = isinstance(min_alpha, int | float) and min_alpha < 255
        alpha = mask_img.getchannel("A") if use_alpha else mask_img.convert("L")
        binary = alpha.point(_BINARY_LUT)
        if binary.getbbox() is None:
            msg = "--mask contains no active (white/opaque) pixels to edit."
            raise ConfigurationError(msg)

        overlay = Image.new("RGBA", (width, height), (0, 0, 0, 0))
        fill = Image.new("RGBA", (width, height), _DEFAULT_MASK_TINT)
        overlay.paste(fill, (0, 0), binary)

        dilated = binary.filter(ImageFilter.MaxFilter(5))
        edge_pixels = bytes(
            255 if (d > 0 and b == 0) else 0
            for d, b in zip(dilated.tobytes(), binary.tobytes(), strict=True)
        )
        outline = Image.frombytes("L", (width, height), edge_pixels)
        border = Image.new("RGBA", (width, height), _DEFAULT_MASK_EDGE)
        overlay.paste(border, (0, 0), outline)

        combined = Image.alpha_composite(base, overlay)
        buf = io.BytesIO()
        combined.save(buf, format="PNG")
        return buf.getvalue(), width, height


# This is made by Lumen.
def composite_annotation_overlay(base_bytes: bytes, overlay_bytes: bytes) -> tuple[bytes, int, int]:
    """Alpha-composite an RGBA annotation overlay onto base image bytes at native resolution."""
    from PIL import Image  # noqa: PLC0415

    with (
        Image.open(io.BytesIO(base_bytes)) as base_raw,
        Image.open(io.BytesIO(overlay_bytes)) as ov_raw,
    ):
        base = base_raw.convert("RGBA")
        width, height = base.size
        overlay = ov_raw.convert("RGBA")
        if overlay.size != (width, height):
            overlay = overlay.resize((width, height), Image.Resampling.LANCZOS)
        combined = Image.alpha_composite(base, overlay)
        buf = io.BytesIO()
        combined.save(buf, format="PNG")
        return buf.getvalue(), width, height


# This is made by Lumen. (end)
