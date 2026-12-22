"""Lumen image studio CLI commands & wiring helpers registered on ``gflow image``.

# This is made by Lumen.

Isolates ``gflow image edit`` and the Slice 3.1 migrated-host helpers (mixed refs,
uncatalogued remote UUIDs, character-by-ID/name, per-call ``-i`` instructions, and
migrated ``image batch``) so ``cli_image.py`` stays concise and rebase-friendly.
"""

# This is made by Lumen.
from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar, cast

import click
from rich.console import Console
from rich.table import Table

from gflow_cli import json_output
from gflow_cli._cli_helpers import (
    OutputFormat,
    _make_provider_dir,
    _resolve_profile,
    _validate_project_id,
    default_project,
    out_file_option,
    output_format_option,
    run_with_handlers,
    safe_path_text,
    spends_credits,
    thinking_level_option,
)
from gflow_cli.api.generation_route import IMAGE_WIRE_MODELS
from gflow_cli.api.image import (
    Aspect,
    GenerateImageRequest,
    Model,
    ThinkingLevel,
    reference_cap_for,
)
from gflow_cli.api.image_upscale import TargetResolution
from gflow_cli.api.transports import lumen_image_edit, lumen_image_upscale
from gflow_cli.api.video import is_media_uuid
from gflow_cli.config import get_settings

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from gflow_cli.api.client import FlowApiClient
    from gflow_cli.api.dto import GeneratedImage

console = Console()

_CmdFn = TypeVar("_CmdFn", bound="Callable[..., object]")

# This is made by Lumen.
_EDIT_MODELS: tuple[str, ...] = (
    "nano2",
    "nano21",
    "nano2.1",
    "nano-2.1",
    "nano3",
    "nano-3",
    "nano_3",
    "nano-banana-3",
    "nano_banana_3",
    "nanobanana3",
    "nano-pro",
    "nanopro",
    "nano2-lite",
)
_EDIT_ASPECTS: tuple[str, ...] = ("9:16", "16:9", "1:1", "4:3", "3:4")


# ---------------------------------------------------------------------------
# Option decorators shared with cli_image.py (keeps cli_image.py compact)
# ---------------------------------------------------------------------------


# This is made by Lumen.
def lumen_upload_project_option(func: _CmdFn) -> _CmdFn:
    """Attach Lumen's ``--project`` option to ``gflow image upload``."""
    return click.option(
        "--project",
        "project_id",
        default=None,
        callback=_validate_project_id,
        help="Existing Flow project id (skips project creation and reuses prior uploads).",
    )(func)


# This is made by Lumen.
def lumen_character_option(func: _CmdFn) -> _CmdFn:
    """Attach Lumen's ``--character`` option (entity UUID or display name) to ``t2i`` / ``i2i``."""
    return click.option(
        "--character",
        "characters",
        multiple=True,
        help="Character entity UUID or display name to reference on flow.google.com (repeatable).",
    )(func)


# This is made by Lumen.
def validate_t2i_characters(*, is_multi_prompt: bool, characters: tuple[str, ...]) -> None:
    """Reject ``--character`` on multi-prompt ``image t2i`` (mirrors ``--reference-entity``)."""
    if is_multi_prompt and characters:
        msg = "--character is single-prompt only on `gflow image t2i`."
        raise click.UsageError(msg)


# This is made by Lumen.
def batch_extra_kwargs(profile_name: str, extra: dict[str, Any]) -> dict[str, Any]:
    """Return optional Lumen kwargs for ``run_manifest_image_batch`` only when provided."""
    out: dict[str, Any] = {}
    project_id = extra.get("project_id")
    instructions: tuple[str, ...] = extra.get("instructions") or ()
    refs: tuple[str, ...] = extra.get("refs") or ()
    characters: tuple[str, ...] = extra.get("characters") or ()
    resolved_project = default_project(project_id, None, profile_name)
    if resolved_project is not None:
        out["project_id"] = resolved_project
    if instructions:
        out["instructions"] = instructions
    if refs:
        out["shared_refs"] = validate_batch_ref_inputs(refs)
    if characters:
        out["shared_characters"] = characters
    return out


# This is made by Lumen.
def lumen_batch_options(func: _CmdFn) -> _CmdFn:
    """Attach Slice 3.1 options (``--project``, ``-i``, ``--ref``, ``--character``) to batch."""
    func = click.option(
        "--character",
        "characters",
        multiple=True,
        help="Shared character entity UUID or display name applied to every row (repeatable).",
    )(func)
    func = click.option(
        "--ref",
        "refs",
        multiple=True,
        help="Shared reference image (local path or Flow media/workflow UUID) for every row.",
    )(func)
    func = click.option(
        "--instruction",
        "-i",
        "instructions",
        multiple=True,
        help="Per-call steering instruction applied to every row without mutating project brief.",
    )(func)
    return click.option(
        "--project",
        "project_id",
        default=None,
        callback=_validate_project_id,
        help="Existing Flow project ID for all batch rows (creates one shared project if omitted).",
    )(func)


# This is made by Lumen.
def validate_batch_ref_inputs(refs: Sequence[str]) -> tuple[str, ...]:
    """Validate CLI ``--ref`` values on ``image batch`` (local existing file or UUID)."""
    validated: list[str] = []
    for raw in refs:
        cleaned = raw.strip()
        if is_media_uuid(cleaned):
            validated.append(cleaned)
            continue
        try:
            resolved = Path(cleaned).resolve(strict=True)
        except (OSError, RuntimeError, ValueError) as exc:
            msg = f"--ref {raw!r} is neither a valid asset UUID nor an existing image file."
            raise click.UsageError(msg) from exc
        if not resolved.is_file():
            msg = f"--ref {raw!r} is not a file."
            raise click.UsageError(msg)
        validated.append(str(resolved))
    return tuple(validated)


# ---------------------------------------------------------------------------
# Slice 3.1 hook for `image t2i` & `image i2i` on flow.google.com
# ---------------------------------------------------------------------------


# This is made by Lumen.
async def try_lumen_studio_images(
    client: FlowApiClient,
    profile_dir: Path,
    project_id: str,
    req: GenerateImageRequest,
    count: int,
    extra_characters: Sequence[str] = (),
) -> list[GeneratedImage] | None:
    """Run ``t2i``/``i2i`` via Lumen's direct studio ``ogiZ0b`` path when needed.

    Returns ``None`` when the upstream transport path should run unchanged (for example on
    mocked unit-test clients, ``labs.google``, or plain requests already served directly).
    """
    if not lumen_image_edit.should_use_lumen_studio_direct(
        client, req, extra_characters=extra_characters
    ):
        return None
    images, _ = await lumen_image_edit.run_lumen_studio_images(
        client,
        profile_dir=profile_dir,
        project_id=project_id,
        req=req,
        count=count,
        extra_characters=extra_characters,
    )
    return images


# ---------------------------------------------------------------------------
# `gflow image edit` validation, rendering, and Click command
# ---------------------------------------------------------------------------


# This is made by Lumen.
def _validate_target(target: str) -> tuple[str, bool]:
    cleaned = target.strip()
    if not cleaned:
        raise click.BadParameter("TARGET must not be blank.", param_hint="TARGET")
    if is_media_uuid(cleaned):
        return cleaned, False
    try:
        resolved = Path(cleaned).resolve(strict=True)
    except (OSError, RuntimeError, ValueError) as exc:
        msg = (
            f"TARGET {target!r} is neither a valid Flow media/workflow UUID "
            "nor an existing local image file."
        )
        raise click.UsageError(msg) from exc
    if not resolved.is_file():
        msg = f"TARGET {target!r} is not a file."
        raise click.UsageError(msg)
    return str(resolved), True


def _validate_edit_exclusivity(
    *,
    is_local: bool,
    project_id: str | None,
    out: Path | None,
    output_file: Path | None,
    crop: str | None,
    crop_aspect: str | None,
    mask: Path | None,
    annotate: Path | None,
) -> None:
    if not is_local and project_id is None:
        msg = "--project is required when editing a remote Flow media or workflow UUID."
        raise click.UsageError(msg)
    if out is not None and output_file is not None:
        msg = "--out and --out-file are mutually exclusive."
        raise click.UsageError(msg)
    if crop is not None and crop_aspect is not None:
        msg = "--crop and --crop-aspect are mutually exclusive."
        raise click.UsageError(msg)
    if mask is not None and annotate is not None:
        msg = "--mask and --annotate are mutually exclusive."
        raise click.UsageError(msg)


def _validate_edit_mode_requirements(
    *,
    clean_prompt: str | None,
    mask: Path | None,
    annotate: Path | None,
    erase: bool,
    has_crop: bool,
    has_gen: bool,
    count: int,
    aspect: str | None,
    thinking_level: str | None,
) -> None:
    if mask is not None and not clean_prompt and not erase:
        msg = "--mask requires --prompt or --erase."
        raise click.UsageError(msg)
    if annotate is not None and not clean_prompt:
        msg = "--annotate requires --prompt."
        raise click.UsageError(msg)
    if erase and mask is None and not clean_prompt:
        msg = "--erase requires --mask or --prompt (describing what to remove)."
        raise click.UsageError(msg)
    if not has_crop and not has_gen:
        msg = "Specify at least one edit action: --prompt, --erase, --crop, or --crop-aspect."
        raise click.UsageError(msg)
    if not has_gen and (count > 1 or aspect is not None or thinking_level is not None):
        msg = "Crop-only edits do not accept -n > 1, --aspect, or --thinking-level."
        raise click.UsageError(msg)


# This is made by Lumen.
def _validate_edit_flags(
    *,
    target: str,
    is_local: bool,
    project_id: str | None,
    prompt: str | None,
    mask: Path | None,
    annotate: Path | None,
    erase: bool,
    crop: str | None,
    crop_aspect: str | None,
    refs: tuple[str, ...],
    characters: tuple[str, ...],
    instructions: tuple[str, ...],
    model: str,
    aspect: str | None,
    count: int,
    thinking_level: str | None,
    out: Path | None,
    output_file: Path | None,
) -> lumen_image_edit.ImageEditRequest:
    _validate_edit_exclusivity(
        is_local=is_local,
        project_id=project_id,
        out=out,
        output_file=output_file,
        crop=crop,
        crop_aspect=crop_aspect,
        mask=mask,
        annotate=annotate,
    )
    clean_prompt = prompt.strip() if prompt is not None else None
    if prompt is not None and not clean_prompt:
        raise click.BadParameter("--prompt must not be blank.", param_hint="--prompt")
    has_crop = crop is not None or crop_aspect is not None
    has_gen = bool(
        clean_prompt
        or erase
        or mask is not None
        or annotate is not None
        or refs
        or characters
        or instructions
    )
    _validate_edit_mode_requirements(
        clean_prompt=clean_prompt,
        mask=mask,
        annotate=annotate,
        erase=erase,
        has_crop=has_crop,
        has_gen=has_gen,
        count=count,
        aspect=aspect,
        thinking_level=thinking_level,
    )

    model_enum = Model.from_cli(model)
    if model_enum not in IMAGE_WIRE_MODELS:
        msg = f"Model {model!r} is not supported for flow.google.com image editing."
        raise click.UsageError(msg)
    validated_refs = validate_batch_ref_inputs(refs)
    cap = reference_cap_for(model_enum)
    total_inputs = 1 + len(validated_refs) + len(characters)
    if total_inputs > cap:
        msg = (
            f"{model_enum.value} accepts at most {cap} reference item(s) including the base image; "
            f"got {total_inputs}"
        )
        raise click.UsageError(msg)

    return lumen_image_edit.ImageEditRequest(
        target=target,
        project_id=project_id,
        prompt=clean_prompt,
        mask_path=mask,
        annotate_path=annotate,
        erase=erase,
        crop_rect=crop,
        crop_aspect=crop_aspect,
        refs=validated_refs,
        characters=tuple(characters),
        instructions=tuple(instructions),
        model=model_enum,
        aspect=Aspect.from_cli(aspect) if aspect is not None else None,
        count=count,
        thinking_level=ThinkingLevel.from_cli(thinking_level),
        out_dir=out,
        out_file=output_file,
    )


# This is made by Lumen.
def _emit_edit_result(
    result: lumen_image_edit.ImageEditResult,
    *,
    output_format: str,
    is_json: bool,
) -> None:
    if is_json or output_format == OutputFormat.JSON.value:
        json_output.emit(result.to_dict())
        return
    if output_format == OutputFormat.ID.value:
        for item in result.images:
            click.echo(item.media_id)
        return
    table = Table(title=f"gflow image edit ({result.mode})")
    table.add_column("media_id", overflow="fold")
    table.add_column("workflow_id", overflow="fold")
    table.add_column("dimensions")
    table.add_column("output_path", overflow="fold")
    for item in result.images:
        dims = f"{item.width}x{item.height}" if (item.width and item.height) else "-"
        out_str = safe_path_text(item.path) if item.path is not None else "-"
        table.add_row(item.media_id, item.workflow_id, dims, out_str)
    console.print(table)


# This is made by Lumen.
@spends_credits(True)
@click.command(
    "edit",
    short_help="Edit an image in Flow's editor (prompt, mask, erase, annotate, crop).",
    help=(
        "Edit an existing Flow image (media/workflow UUID) or local image file on "
        "flow.google.com.\n\n"
        "Supports Flow's native server-side crop (sAVZzc, 0 credits), generative prompt "
        "editing (ogiZ0b with base-image type=2), masked inpainting / object removal "
        "(--mask / --erase via Flow's hidden canvas upload pipeline), RGBA annotation "
        "overlays (--annotate), extra --ref images, --character entities, and per-call -i "
        "instructions.\n\n"
        "\b\n"
        "Examples:\n"
        '  gflow image edit <media-uuid> --project <pid> --prompt "make the sky sunset gold"\n'
        "  gflow image edit <media-uuid> --project <pid> --crop-aspect 16:9 --out ./out\n"
        "  gflow image edit <media-uuid> --project <pid> --mask mask.png --erase --out ./out\n"
        '  gflow image edit photo.png --project <pid> --annotate notes.png --prompt "apply notes"'
    ),
)
@click.argument("target", metavar="MEDIA_OR_PATH")
@click.option(
    "--project",
    "project_id",
    default=None,
    callback=_validate_project_id,
    help="Flow project ID (required for remote media/workflow UUID targets).",
)
@click.option(
    "-p",
    "--prompt",
    default=None,
    help="Edit, inpaint, or erase instruction sent to Flow's image editor.",
)
@click.option(
    "--mask",
    type=click.Path(exists=True, dir_okay=False, readable=True, resolve_path=True, path_type=Path),
    default=None,
    help="Mask image (white/opaque pixels mark the edit or erase region).",
)
@click.option(
    "--erase",
    is_flag=True,
    default=False,
    help="Erase/remove objects in the --mask region or named in --prompt.",
)
@click.option(
    "--annotate",
    type=click.Path(exists=True, dir_okay=False, readable=True, resolve_path=True, path_type=Path),
    default=None,
    help="RGBA transparent annotation/drawing overlay composited onto the base image.",
)
@click.option(
    "--crop",
    default=None,
    metavar="X,Y,W,H",
    help="Server-side crop box via sAVZzc (normalized 0..1 floats or pixel coordinates).",
)
@click.option(
    "--crop-aspect",
    default=None,
    metavar="RATIO",
    help="Server-side centered crop to aspect ratio via sAVZzc (e.g. 16:9, 9:16, 1:1, 4:3, 3:4).",
)
@click.option(
    "--ref",
    "refs",
    multiple=True,
    help="Additional reference image (local path or remote Flow media/workflow UUID). Repeatable.",
)
@click.option(
    "--character",
    "characters",
    multiple=True,
    help="Character entity UUID or display name to reference during edit. Repeatable.",
)
@click.option(
    "-i",
    "--instruction",
    "instructions",
    multiple=True,
    help="Per-call steering instruction folded into the edit prompt (never mutates project brief).",
)
@click.option(
    "--model",
    default="nano2",
    show_default=True,
    type=click.Choice(_EDIT_MODELS, case_sensitive=False),
    help="Image model for generative edits (nano2/nano3 are 0 credits on Ultra).",
)
@click.option(
    "--aspect",
    default=None,
    type=click.Choice(_EDIT_ASPECTS),
    help="Target aspect ratio for generative edit (omit to preserve source aspect ratio).",
)
@click.option(
    "-n",
    "--count",
    default=1,
    show_default=True,
    type=click.IntRange(1, 4),
    help="Number of edited variants to generate (1-4).",
)
@thinking_level_option
@click.option(
    "--out",
    "out",
    default=None,
    type=click.Path(file_okay=False, path_type=Path),
    help="Directory to download magic-byte-verified output image(s) into.",
)
@out_file_option(help="Explicit output file path for the edited image.")
@click.option("--profile", default=None, help="Profile name (overrides default).")
@output_format_option(has_out_file=True)
def edit_subcommand(  # NOSONAR(S107) - one parameter per Click option
    target: str,
    project_id: str | None,
    prompt: str | None,
    mask: Path | None,
    erase: bool,
    annotate: Path | None,
    crop: str | None,
    crop_aspect: str | None,
    refs: tuple[str, ...],
    characters: tuple[str, ...],
    instructions: tuple[str, ...],
    model: str,
    aspect: str | None,
    count: int,
    thinking_level: str | None,
    out: Path | None,
    output_file: Path | None,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Edit an image in Flow's editor (crop, prompt edit, mask, erase, annotate)."""
    resolved_target, is_local = _validate_target(target)
    profile_name = _resolve_profile(profile)
    resolved_project = default_project(project_id, None, profile_name)
    req = _validate_edit_flags(
        target=resolved_target,
        is_local=is_local,
        project_id=resolved_project,
        prompt=prompt,
        mask=mask,
        annotate=annotate,
        erase=erase,
        crop=crop,
        crop_aspect=crop_aspect,
        refs=refs,
        characters=characters,
        instructions=instructions,
        model=model,
        aspect=aspect,
        count=count,
        thinking_level=thinking_level,
        out=out,
        output_file=output_file,
    )
    provider_dir = _make_provider_dir(profile_name)
    is_json = as_json or output_format == OutputFormat.JSON.value

    async def _act() -> None:
        result = await lumen_image_edit.edit_image(provider_dir, req, settings=get_settings())
        _emit_edit_result(result, output_format=output_format, is_json=is_json)

    run_with_handlers(
        _act,
        cli_command="image edit",
        as_json=is_json,
        output_format=output_format,
    )


# ---------------------------------------------------------------------------
# `gflow image upscale-batch` (single-session concurrent direct SPrCad)
# ---------------------------------------------------------------------------


# This is made by Lumen.
_UPSCALE_SCALES: dict[str, TargetResolution] = {
    "2k": TargetResolution.RES_2K,
    "4k": TargetResolution.RES_4K,
    "8k": TargetResolution.RES_8K,
}


# This is made by Lumen.
def _load_batch_media_ids(
    media_ids: tuple[str, ...],
    ids_file: Path | None,
) -> tuple[str, ...]:
    collected: list[str] = [m.strip() for m in media_ids if m.strip()]
    if ids_file is not None:
        raw = ids_file.read_text(encoding="utf-8").strip()
        if raw.startswith("["):
            parsed: object = json.loads(raw)
            if not isinstance(parsed, list):
                msg = f"--ids-file {ids_file} JSON must be a list of media UUID strings."
                raise click.UsageError(msg)
            parsed_items = cast("list[object]", parsed)
            if not all(isinstance(x, str) for x in parsed_items):
                msg = f"--ids-file {ids_file} JSON must be a list of media UUID strings."
                raise click.UsageError(msg)
            collected.extend(
                item.strip() for item in parsed_items if isinstance(item, str) and item.strip()
            )
        else:
            for line in raw.splitlines():
                tok = line.strip()
                if tok and not tok.startswith("#"):
                    collected.append(tok)
    deduped = tuple(dict.fromkeys(collected))
    if not deduped:
        msg = "Provide at least one MEDIA_ID argument or a non-empty --ids-file."
        raise click.UsageError(msg)
    for mid in deduped:
        if not is_media_uuid(mid):
            msg = f"Invalid MEDIA_ID {mid!r}: expected a 36-character Flow media UUID."
            raise click.UsageError(msg)
    return deduped


# This is made by Lumen.
def _emit_upscale_batch_result(
    result: lumen_image_upscale.UpscaleBatchResult,
    *,
    output_format: str,
    is_json: bool,
) -> None:
    if is_json or output_format == OutputFormat.JSON.value:
        json_output.emit(result.to_dict())
        return
    if output_format == OutputFormat.ID.value:
        for item in result.items:
            if item.ok and item.path is not None:
                click.echo(safe_path_text(item.path))
        return
    table = Table(
        title=(
            f"gflow image upscale-batch ({result.scale.upper()} — "
            f"{result.succeeded}/{result.requested} ok)"
        )
    )
    table.add_column("media_id", overflow="fold")
    table.add_column("status")
    table.add_column("dimensions")
    table.add_column("transport")
    table.add_column("secs")
    table.add_column("output_path", overflow="fold")
    for item in result.items:
        dims = f"{item.width}x{item.height}" if (item.width and item.height) else "-"
        out_str = (
            safe_path_text(item.path)
            if item.ok and item.path is not None
            else (item.error or "failed")
        )
        table.add_row(
            item.media_id,
            "ok" if item.ok else "failed",
            dims,
            item.transport,
            f"{item.elapsed_s:.1f}",
            out_str,
        )
    console.print(table)


# This is made by Lumen.
@spends_credits(False)
def _parse_jitter_range(raw: str | None) -> tuple[float, float]:
    """Parse ``--jitter`` as ``MIN-MAX`` or a single float (``0`` disables pacing)."""
    if raw is None or not raw.strip():
        return lumen_image_upscale._DEFAULT_JITTER_RANGE
    cleaned = raw.strip()
    if "-" in cleaned:
        parts = cleaned.split("-", 1)
        try:
            lo, hi = float(parts[0]), float(parts[1])
        except ValueError as exc:
            msg = f"Invalid --jitter value {raw!r}; expected 'MIN-MAX' (e.g. '5-10') or '0'."
            raise click.BadParameter(msg) from exc
        if lo < 0 or hi < 0:
            msg = f"Invalid --jitter value {raw!r}; bounds must be >= 0."
            raise click.BadParameter(msg)
        return (min(lo, hi), max(lo, hi))
    try:
        val = float(cleaned)
    except ValueError as exc:
        msg = f"Invalid --jitter value {raw!r}; expected 'MIN-MAX' (e.g. '5-10') or '0'."
        raise click.BadParameter(msg) from exc
    if val < 0:
        msg = f"Invalid --jitter value {raw!r}; value must be >= 0."
        raise click.BadParameter(msg)
    return (val, val)


@click.command(
    "upscale-batch",
    short_help="Batch-upscale images (2K/4K/8K) in one session with WAF-safe pacing.",
    help=(
        "Upscale multiple Flow images to 2K, 4K, or 8K in a single browser session (0 credits; "
        "4K/8K require Flow Ultra).\n\n"
        "Reuses one browser and session shell across the batch, defaulting to sequential "
        "``--concurrency 1`` with random ``--jitter 5-10`` seconds between upscales so Flow's "
        "reCAPTCHA cadence WAF is not triggered. Any WAF refusal (exit 10) aborts the batch "
        "immediately without retrying. Already-saved files in ``--out`` are skipped unless "
        "``--overwrite`` is passed.\n\n"
        "\b\n"
        "Examples:\n"
        "  gflow image upscale-batch <uuid1> <uuid2> --scale 4k --project <pid> --out ./4k\n"
        "  gflow image upscale-batch --ids-file ids.json --scale 4k --project <pid> --json"
    ),
)
@click.argument("media_ids", nargs=-1, metavar="[MEDIA_ID ...]")
@click.option(
    "--ids-file",
    "ids_file",
    default=None,
    type=click.Path(exists=True, dir_okay=False, readable=True, resolve_path=True, path_type=Path),
    help="Path to a newline-delimited text file or JSON list of Flow media UUIDs.",
)
@click.option(
    "--scale",
    "scale",
    required=True,
    type=click.Choice(["2k", "4k", "8k"], case_sensitive=False),
    help="Target resolution: 2k, 4k, or 8k (4k/8k require Flow Ultra; 0 credits).",
)
@click.option(
    "--project",
    "project_id",
    default=None,
    callback=_validate_project_id,
    help="Flow project ID owning the media items (or GFLOW_CLI_PROJECT).",
)
@click.option(
    "--out",
    "out",
    default=None,
    type=click.Path(file_okay=False, path_type=Path),
    help="Output directory (files written under <out>/images/YYYY-MM-DD/<uuid>_<scale>.jpg).",
)
@click.option(
    "--concurrency",
    "concurrency",
    default=1,
    show_default=True,
    type=click.IntRange(1, 6),
    help="Maximum concurrent SPrCad requests (1-6; default 1 stays under WAF cadence).",
)
@click.option(
    "--jitter",
    "jitter",
    default="5-10",
    show_default=True,
    help="Random pause in seconds between upscales ('MIN-MAX', e.g. '5-10', or '0' to disable).",
)
@click.option(
    "--overwrite",
    is_flag=True,
    default=False,
    help="Re-upscale even when a valid <uuid>_<scale> file already exists in --out.",
)
@click.option(
    "--transport",
    "transport",
    default=None,
    type=click.Choice(["direct_http", "ui_automation"]),
    help="Override transport (default: direct_http with automatic same-browser UI fallback).",
)
@click.option("--profile", default=None, help="Profile name (overrides default).")
@output_format_option(has_out_file=False)
def upscale_batch_subcommand(  # NOSONAR(S107) - one parameter per Click option
    media_ids: tuple[str, ...],
    ids_file: Path | None,
    scale: str,
    project_id: str | None,
    out: Path | None,
    concurrency: int,
    jitter: str,
    overwrite: bool,
    transport: str | None,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Upscale a batch of Flow images to 2K, 4K, or 8K in one browser session (0 credits)."""
    resolved_ids = _load_batch_media_ids(media_ids, ids_file)
    jitter_range = _parse_jitter_range(jitter)
    profile_name = _resolve_profile(profile)
    resolved_project = default_project(project_id, None, profile_name)
    if resolved_project is None:
        msg = "--project is required (or set GFLOW_CLI_PROJECT)."
        raise click.UsageError(msg)
    scale_label = scale.lower()
    target_res = _UPSCALE_SCALES[scale_label]
    settings = get_settings()
    out_dir = out if out is not None else settings.output_dir
    provider_dir = _make_provider_dir(profile_name)
    is_json = as_json or output_format == OutputFormat.JSON.value

    async def _act() -> None:
        result = await lumen_image_upscale.upsample_images_batch(
            provider_dir,
            media_ids=resolved_ids,
            project_id=resolved_project,
            target_resolution=target_res,
            scale_label=scale_label,
            out_dir=out_dir,
            concurrency=concurrency,
            jitter_range=jitter_range,
            overwrite=overwrite,
            transport=transport,
            settings=settings,
        )
        _emit_upscale_batch_result(result, output_format=output_format, is_json=is_json)
        if result.succeeded == 0 and result.failed > 0:
            raise click.exceptions.Exit(1)

    run_with_handlers(
        _act,
        cli_command="image upscale-batch",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
def register_lumen_image_commands(image_group: click.Group) -> None:
    """Register Lumen image studio subcommands (edit, upscale-batch) onto ``gflow image``."""
    image_group.add_command(edit_subcommand, name="edit")
    image_group.add_command(upscale_batch_subcommand, name="upscale-batch")


# This is made by Lumen. (end)
