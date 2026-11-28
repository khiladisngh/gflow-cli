"""Lumen remote character update subcommand registered on ``gflow character``.

# This is made by Lumen.

Keeps ``cli_character.py`` concise and rebase-friendly by isolating ``gflow character edit``
and its option validation / rendering helpers here.
"""

# This is made by Lumen.
from __future__ import annotations

from pathlib import Path

import click
from rich.console import Console
from rich.markup import escape

from gflow_cli import json_output
from gflow_cli._cli_helpers import (
    OutputFormat,
    _make_provider_dir,
    _resolve_profile,
    _validate_project_id,
    output_format_option,
    run_with_handlers,
    spends_credits,
)
from gflow_cli.api.character import Character, canonical_voice
from gflow_cli.api.transports import lumen_characters
from gflow_cli.api.video import is_media_uuid

console = Console()


# This is made by Lumen.
def _normalize_voice_opt(value: str | None) -> str | None:
    if value is None:
        return None
    canonical = canonical_voice(value)
    if canonical is None:
        raise click.BadParameter(
            f"unknown voice: {value!r} — run `gflow character voices` for valid names",
            param_hint="--voice",
        )
    return canonical


# This is made by Lumen.
def _validate_image_ref_opt(value: str | None, *, param_hint: str) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    if not cleaned:
        raise click.BadParameter(f"{param_hint} must not be empty or blank.", param_hint=param_hint)
    if is_media_uuid(cleaned):
        return cleaned
    candidate = Path(cleaned)
    if not candidate.is_file():
        raise click.BadParameter(
            f"file not found (and not a media/workflow UUID): {cleaned!r}",
            param_hint=param_hint,
        )
    return str(candidate)


# This is made by Lumen.
def _validate_edit_options(
    *,
    entity_id: str | None,
    name: str | None,
    new_name: str | None,
    voice: str | None,
    clear_voice: bool,
    personality: str | None,
    clear_personality: bool,
    image: str | None,
    body_image: str | None,
    clear_body: bool,
) -> lumen_characters.CharacterEditRequest:
    if (entity_id is None) == (name is None):
        if entity_id is None:
            raise click.UsageError("Provide either --id or --name.")
        raise click.UsageError("--id and --name are mutually exclusive.")
    if voice is not None and clear_voice:
        raise click.UsageError("--voice and --clear-voice are mutually exclusive.")
    if personality is not None and clear_personality:
        raise click.UsageError("--personality and --clear-personality are mutually exclusive.")
    if body_image is not None and clear_body:
        raise click.UsageError("--body-image and --clear-body are mutually exclusive.")

    clean_new_name: str | None = None
    if new_name is not None:
        clean_new_name = new_name.strip()
        if not clean_new_name:
            raise click.BadParameter("--new-name must not be blank.", param_hint="--new-name")

    norm_voice = _normalize_voice_opt(voice)
    clean_image = _validate_image_ref_opt(image, param_hint="--image")
    clean_body = _validate_image_ref_opt(body_image, param_hint="--body-image")

    effective_personality = personality
    effective_clear_personality = clear_personality
    if effective_personality == "":
        effective_personality = None
        effective_clear_personality = True

    req = lumen_characters.CharacterEditRequest(
        new_name=clean_new_name,
        voice=norm_voice,
        clear_voice=clear_voice,
        personality=effective_personality,
        clear_personality=effective_clear_personality,
        image_ref=clean_image,
        body_image_ref=clean_body,
        clear_body=clear_body,
    )
    if not req.has_any_changes():
        raise click.UsageError(
            "Provide at least one change: --new-name, --voice, --clear-voice, "
            "--personality, --clear-personality, --image, --body-image, or --clear-body."
        )
    return req


# This is made by Lumen.
def _char_to_dict(c: Character) -> dict[str, object]:
    return {
        "entity_id": c.entity_id,
        "display_name": c.display_name,
        "project_id": c.project_id,
        "workflow_ids": list(c.workflow_ids),
        "voice": c.voice,
        "personality": c.personality,
        "thumbnail_media_id": c.thumbnail_media_id,
    }


# This is made by Lumen.
def _emit_updated(char: Character, *, output_format: str, is_json: bool) -> None:
    if is_json or output_format == OutputFormat.JSON.value:
        json_output.emit({"status": "ok", "character": _char_to_dict(char)})
    elif output_format == OutputFormat.ID.value:
        click.echo(char.entity_id)
    else:
        console.print(
            f"[bold green]Character updated:[/bold green] [bold]{escape(char.display_name)}[/bold]"
        )
        console.print(f"  entity_id:  {char.entity_id}")
        console.print(f"  project_id: {char.project_id}")
        console.print(f"  voice:      {char.voice or '-'}")
        console.print(f"  personality:{escape(char.personality) if char.personality else '-'}")
        console.print(f"  refs ({len(char.workflow_ids)}):")
        for wf in char.workflow_ids:
            console.print(f"    {wf}")


# This is made by Lumen.
@spends_credits(False)
@click.command("edit")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project id.",
)
@click.option("--id", "entity_id", default=None, help="Character entity id.")
@click.option(
    "--name",
    "name",
    default=None,
    help="Current character display name (exact match).",
)
@click.option("--new-name", default=None, help="New display name for the character.")
@click.option(
    "--voice",
    default=None,
    help="Preset voice name (case-insensitive). See `gflow character voices`.",
)
@click.option(
    "--clear-voice",
    is_flag=True,
    default=False,
    help="Remove the character's assigned voice.",
)
@click.option(
    "--personality",
    default=None,
    help="Updated personality notes for the character (empty string clears).",
)
@click.option(
    "--clear-personality",
    is_flag=True,
    default=False,
    help="Clear the character's personality notes.",
)
@click.option(
    "--image",
    "image",
    default=None,
    metavar="PATH_OR_UUID",
    help=(
        "Replace the portrait (slot 0) image with a local image file or project "
        "media/workflow UUID."
    ),
)
@click.option(
    "--body-image",
    "body_image",
    default=None,
    metavar="PATH_OR_UUID",
    help=(
        "Set or replace the body (slot 1) image with a local image file or project "
        "media/workflow UUID."
    ),
)
@click.option(
    "--clear-body",
    is_flag=True,
    default=False,
    help="Remove the character's body (slot 1) image.",
)
@click.option("--profile", default=None, help="Profile name (overrides default).")
@output_format_option(default="table", help="Output format (json|table|id).")
def edit_subcommand(
    project_id: str,  # NOSONAR(S107) - one parameter per Click option
    entity_id: str | None,
    name: str | None,
    new_name: str | None,
    voice: str | None,
    clear_voice: bool,
    personality: str | None,
    clear_personality: bool,
    image: str | None,
    body_image: str | None,
    clear_body: bool,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Edit an existing Character's name, voice, personality, or reference images (0 credits)."""
    edit_req = _validate_edit_options(
        entity_id=entity_id,
        name=name,
        new_name=new_name,
        voice=voice,
        clear_voice=clear_voice,
        personality=personality,
        clear_personality=clear_personality,
        image=image,
        body_image=body_image,
        clear_body=clear_body,
    )
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)

    async def _act() -> None:
        updated = await lumen_characters.edit_remote_character(
            provider_dir,
            project_id,
            entity_id=entity_id,
            name=name,
            edit=edit_req,
        )
        _emit_updated(updated, output_format=output_format, is_json=is_json)

    run_with_handlers(
        _act,
        cli_command="character edit",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
def register_lumen_character_commands(group: click.Group) -> None:
    """Attach Lumen character update subcommands onto ``gflow character``."""
    group.add_command(edit_subcommand)
