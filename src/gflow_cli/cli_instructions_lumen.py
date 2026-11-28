"""Lumen single-card update subcommand registered on ``gflow instructions``.

# This is made by Lumen.

Keeps ``cli_instructions.py`` concise and rebase-friendly by isolating
``gflow instructions edit`` here while reusing the upstream helpers in
:mod:`gflow_cli.cli_instructions`.
"""

# This is made by Lumen.
from __future__ import annotations

from typing import TYPE_CHECKING, Any

import click
from rich.console import Console
from rich.markup import escape

from gflow_cli import cli_instructions, json_output
from gflow_cli._cli_helpers import (
    OutputFormat,
    output_format_option,
    run_with_handlers,
    spends_credits,
)
from gflow_cli.api.image import AgentInstruction

if TYPE_CHECKING:
    from pathlib import Path

console = Console()


# This is made by Lumen.
def _remove_refs_from_lists(
    image_ids: list[str],
    char_ids: list[str],
    rm_refs: tuple[str, ...],
    *,
    card_title: str,
) -> None:
    """Remove each ref in ``rm_refs`` from ``image_ids`` or ``char_ids`` (exit 2 if absent)."""
    for raw_ref in rm_refs:
        ref = raw_ref.strip()
        if ref in image_ids:
            image_ids.remove(ref)
            continue
        if ref in char_ids:
            char_ids.remove(ref)
            continue
        short = ref.split("/")[-1] if "/" in ref else ref
        if short in char_ids:
            char_ids.remove(short)
            continue
        cli_instructions._fail(  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
            f"reference {raw_ref!r} is not currently attached to card {card_title!r}."
        )


# This is made by Lumen.
def _append_unique(target: list[str], additions: list[str]) -> None:
    for item in additions:
        if item not in target:
            target.append(item)


# This is made by Lumen.
def _card_to_dict(card: AgentInstruction) -> dict[str, Any]:
    return {
        "id": card.id,
        "title": card.resolved_title(),
        "enabled": card.enabled,
        "text": card.text,
        "image_media_ids": list(card.image_media_ids),
        "character_ids": list(card.character_ids),
    }


# This is made by Lumen.
def _validate_edit_inputs(
    *,
    title: str | None,
    card_id: str | None,
    new_title: str | None,
    new_text: str | None,
    add_refs: tuple[str, ...],
    rm_refs: tuple[str, ...],
    clear_refs: bool,
    set_enabled: bool | None,
) -> str | None:
    cli_instructions._require_one_selector(title, card_id)  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
    if clear_refs and (add_refs or rm_refs):
        raise click.UsageError("--clear-refs cannot be combined with --add-ref or --rm-ref.")
    clean_title: str | None = None
    if new_title is not None:
        clean_title = new_title.strip()
        if not clean_title:
            raise click.BadParameter("--title must not be empty or blank.", param_hint="--title")
    for ref in add_refs:
        if not ref.strip():
            raise click.BadParameter(
                "--add-ref must not be empty or blank.", param_hint="--add-ref"
            )
    for ref in rm_refs:
        if not ref.strip():
            raise click.BadParameter("--rm-ref must not be empty or blank.", param_hint="--rm-ref")
    has_change = (
        clean_title is not None
        or new_text is not None
        or bool(add_refs)
        or bool(rm_refs)
        or clear_refs
        or set_enabled is not None
    )
    if not has_change:
        raise click.UsageError(
            "Provide at least one change: --title, --text, --add-ref, --rm-ref, "
            "--clear-refs, --enable, or --disable."
        )
    return clean_title


# This is made by Lumen.
async def _run_edit(
    *,
    profile_dir: Path,
    transport: str | None,
    project_id: str,
    title: str | None,
    card_id: str | None,
    new_title: str | None,
    new_text: str | None,
    add_refs: tuple[str, ...],
    rm_refs: tuple[str, ...],
    clear_refs: bool,
    set_enabled: bool | None,
    output_format: str,
    is_json: bool,
) -> None:
    async with cli_instructions.FlowApiClient(
        profile_dir=profile_dir, transport=transport
    ) as client:
        brief = await client.get_agent_info(project_id)
        card = cli_instructions._select(brief, title=title, card_id=card_id)  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
        if clear_refs:
            image_ids: list[str] = []
            char_ids: list[str] = []
        else:
            image_ids = list(card.image_media_ids)
            char_ids = list(card.character_ids)
            if rm_refs:
                _remove_refs_from_lists(
                    image_ids, char_ids, rm_refs, card_title=card.resolved_title()
                )
            if add_refs:
                added_imgs, added_chars = await cli_instructions.classify_refs(
                    client, project_id, add_refs
                )
                _append_unique(image_ids, added_imgs)
                _append_unique(char_ids, added_chars)

        updated = cli_instructions.build_card(
            title=new_title if new_title is not None else card.title,
            text=new_text if new_text is not None else card.text,
            image_ids=image_ids,
            char_ids=char_ids,
            enabled=set_enabled if set_enabled is not None else card.enabled,
            card_id=card.id,
        )
        new_cards = tuple(updated if c is card else c for c in brief.cards)
        await client.patch_agent_info(project_id, enabled=brief.enabled, cards=new_cards)

    if is_json or output_format == OutputFormat.JSON.value:
        json_output.emit(
            {
                "status": "ok",
                "command": "instructions edit",
                "project_id": project_id,
                "card": _card_to_dict(updated),
            }
        )
    elif output_format == OutputFormat.ID.value:
        click.echo(updated.id)
    else:
        state = "enabled" if updated.enabled else "disabled"
        console.print(
            f"[green]Updated[/green] {state} card [bold]{escape(updated.resolved_title())}[/bold] "
            f"({updated.id}) in project {project_id}."
        )


# This is made by Lumen.
@spends_credits(False)
@click.command(
    "edit",
    short_help="Edit a single instruction card in place (by title or --id).",
    help=(
        "Update one instruction card in place without replacing the whole brief "
        "(credits-free). Preserves the card's id, position, untouched fields, and "
        "the project's master agent-mode switch.\n\n"
        "\b\n"
        "Examples:\n"
        '  gflow instructions edit "Crayon style" --text "bold 2D ink drawing" --project <id>\n'
        '  gflow instructions edit --id <card-id> --title "Hero look" '
        "--add-ref ./mood.png --disable --project <id>"
    ),
)
@cli_instructions._selector_options  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
@click.option("--title", "new_title", default=None, help="New display title for the card.")
@click.option("--text", "new_text", default=None, help="New guideline text for the card.")
@click.option(
    "--add-ref",
    "add_refs",
    multiple=True,
    metavar="REF",
    help="Add a reference (local image path, media UUID, or character id/name; repeatable).",
)
@click.option(
    "--rm-ref",
    "rm_refs",
    multiple=True,
    metavar="REF",
    help="Remove an existing image media UUID or character reference from the card (repeatable).",
)
@click.option(
    "--clear-refs",
    is_flag=True,
    default=False,
    help="Remove all image and character references from the card.",
)
@click.option(
    "--enable/--disable",
    "set_enabled",
    default=None,
    help="Enable (--enable) or disable (--disable) this card.",
)
@cli_instructions._common_options  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
@output_format_option(help="Output format (json|table|id).")
def edit_subcommand(
    title: str | None,  # NOSONAR(S107) - one parameter per Click option
    card_id: str | None,
    new_title: str | None,
    new_text: str | None,
    add_refs: tuple[str, ...],
    rm_refs: tuple[str, ...],
    clear_refs: bool,
    set_enabled: bool | None,
    project_id: str,
    profile: str | None,
    transport: str | None,
    as_json: bool = False,
    output_format: str = "table",
) -> None:
    """Edit the instruction card selected by TITLE or --id in place."""
    clean_title = _validate_edit_inputs(
        title=title,
        card_id=card_id,
        new_title=new_title,
        new_text=new_text,
        add_refs=add_refs,
        rm_refs=rm_refs,
        clear_refs=clear_refs,
        set_enabled=set_enabled,
    )
    is_json = as_json or output_format == OutputFormat.JSON.value
    provider_dir = cli_instructions._prepare(profile)  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
    run_with_handlers(
        lambda: _run_edit(
            profile_dir=provider_dir,
            transport=transport,
            project_id=project_id,
            title=title,
            card_id=card_id,
            new_title=clean_title,
            new_text=new_text,
            add_refs=add_refs,
            rm_refs=rm_refs,
            clear_refs=clear_refs,
            set_enabled=set_enabled,
            output_format=output_format,
            is_json=is_json,
        ),
        cli_command="instructions edit",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
def register_lumen_instructions_commands(group: click.Group) -> None:
    """Attach Lumen single-card edit subcommand onto ``gflow instructions``."""
    group.add_command(edit_subcommand)
