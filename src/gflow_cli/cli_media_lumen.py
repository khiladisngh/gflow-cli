"""Lumen remote media CRUD subcommands registered on ``gflow media``.

# This is made by Lumen.

Keeps ``cli_media.py`` concise and rebase-friendly by isolating all Lumen media library
commands (``list``, ``download``, ``rename``, ``favorite``, ``unfavorite``, ``rm``,
``empty-trash``) and their formatting helpers here.
"""

# This is made by Lumen.
from __future__ import annotations

import sys
from pathlib import Path

import click
from rich.console import Console
from rich.markup import escape
from rich.table import Table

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
from gflow_cli.api.transports import lumen_media
from gflow_cli.errors import ProblemDetails

console = Console()


# This is made by Lumen.
def _is_interactive() -> bool:
    if not sys.stdin.isatty():
        return False
    if sys.platform == "win32":
        # Windows reports NUL (subprocess.DEVNULL) as FILE_TYPE_CHAR so isatty() is True;
        # verify stdin is an actual console handle before prompting interactively.
        try:
            import ctypes  # noqa: PLC0415
            import msvcrt  # noqa: PLC0415

            windll = getattr(ctypes, "windll", None)
            if windll is not None:
                handle = msvcrt.get_osfhandle(sys.stdin.fileno())
                mode = ctypes.c_ulong()
                return bool(windll.kernel32.GetConsoleMode(handle, ctypes.byref(mode)))
        except (AttributeError, OSError, ValueError):
            return False
    return True


# This is made by Lumen.
def _require_non_blank(value: str, *, param_hint: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise click.BadParameter(f"{param_hint} must not be empty or blank.", param_hint=param_hint)
    return cleaned


# This is made by Lumen.
def _confirm_destructive(prompt: str, *, detail: str, yes: bool, is_json: bool) -> None:
    if yes:
        return
    if not _is_interactive():
        if is_json:
            problem = ProblemDetails(
                type="https://gflow-cli.dev/errors/confirmation-required",
                title="Confirmation required",
                status=400,
                detail=detail,
                charged="no",
            )
            json_output.emit(dict(problem))
            sys.exit(2)
        click.echo(f"Error: Invalid value for '--yes': {detail}", err=True)
        sys.exit(2)
    if not click.confirm(prompt, default=False):
        click.echo("Aborted.")
        sys.exit(0)


# This is made by Lumen.
def _emit_media_table(items: list[lumen_media.RemoteMediaItem]) -> None:
    tbl = Table(show_header=True, header_style="bold")
    for col in ("MEDIA_ID", "TYPE", "TITLE", "FAV", "TRASH", "DIMS", "CREATED"):
        tbl.add_column(col)
    for item in items:
        dims = f"{item.width}x{item.height}" if (item.width and item.height) else "-"
        created = item.created_at[:16].replace("T", " ") if item.created_at else "-"
        tbl.add_row(
            item.media_id,
            item.media_type,
            escape(item.title or "<untitled>"),
            "*" if item.is_favorite else "-",
            "yes" if item.is_trashed else "-",
            dims,
            created,
        )
    console.print(tbl)


# This is made by Lumen.
def _emit_update_result(
    res: lumen_media.MediaUpdateResult,
    *,
    profile_name: str,
    action: str,
    output_format: str,
    is_json: bool,
) -> None:
    if is_json or output_format == OutputFormat.JSON.value:
        json_output.emit(
            {
                "status": "ok",
                "action": action,
                **res.to_dict(),
                "profile": profile_name,
                "charged": "no",
            }
        )
    elif output_format == OutputFormat.ID.value:
        click.echo(res.media_id)
    elif action == "rename":
        console.print(
            f"[green]Renamed media[/green] [bold]{res.media_id}[/bold] "
            f"to '[bold]{escape(res.title)}[/bold]'"
        )
    elif action == "favorite":
        console.print(f"[green]Favorited media[/green] [bold]{res.media_id}[/bold]")
    else:
        console.print(f"[green]Unfavorited media[/green] [bold]{res.media_id}[/bold]")


# This is made by Lumen.
@spends_credits(False)
@click.command("list")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID to list media from.",
)
@click.option(
    "--type",
    "media_type",
    type=click.Choice(["all", "image", "video"], case_sensitive=False),
    default="all",
    show_default=True,
    help="Filter by media type.",
)
@click.option(
    "--trashed",
    is_flag=True,
    default=False,
    help="Show only trashed (binned) media items.",
)
@click.option(
    "--include-trashed",
    is_flag=True,
    default=False,
    help="Include trashed items alongside active media.",
)
@click.option(
    "--favorites",
    is_flag=True,
    default=False,
    help="Show only favorited media items.",
)
@click.option(
    "--collection",
    default=None,
    help="Filter by collection ID or exact collection name.",
)
@click.option(
    "--search",
    default=None,
    help="Case-insensitive substring search across title, prompt, IDs, and collection names.",
)
@click.option(
    "--limit",
    default=50,
    show_default=True,
    type=click.IntRange(min=1),
    help="Maximum media items to return.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def list_subcommand(
    project_id: str,
    media_type: str,
    trashed: bool,
    include_trashed: bool,
    favorites: bool,
    collection: str | None,
    search: str | None,
    limit: int,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """List remote media items in a Flow project from flow.google.com."""
    if trashed and include_trashed:
        raise click.UsageError("--trashed and --include-trashed cannot be used together.")
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)
    criteria = lumen_media.MediaFilter(
        media_type=media_type.lower(),
        trashed=trashed,
        include_trashed=include_trashed,
        favorites=favorites,
        collection=collection,
        search=search,
        limit=limit,
    )

    async def _act() -> None:
        items = await lumen_media.list_remote_media(provider_dir, project_id, criteria=criteria)
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    "source": "remote",
                    "project_id": project_id,
                    "profile": profile_name,
                    "items": [item.to_dict() for item in items],
                    "total": len(items),
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            for item in items:
                click.echo(item.media_id)
        else:
            _emit_media_table(items)

    run_with_handlers(
        _act,
        cli_command="media list",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
@spends_credits(False)
@click.command("download")
@click.argument("media_id", metavar="MEDIA_ID")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the media item.",
)
@click.option(
    "--out",
    "out_path",
    type=click.Path(path_type=Path),
    default=None,
    help="Output file path or directory (defaults to <output-dir>/media/<media_id>.<ext>).",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def download_subcommand(
    media_id: str,
    project_id: str,
    out_path: Path | None,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Download an image or video directly from flow.google.com."""
    clean_id = _require_non_blank(media_id, param_hint="MEDIA_ID")
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)

    async def _act() -> None:
        downloaded = await lumen_media.download_remote_media(
            provider_dir, clean_id, project_id, out=out_path
        )
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    **downloaded.to_dict(),
                    "profile": profile_name,
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            click.echo(str(downloaded.path))
        else:
            console.print(
                f"[green]Downloaded {downloaded.media_type}[/green] "
                f"[bold]{downloaded.media_id}[/bold] -> {downloaded.path} "
                f"({downloaded.size_bytes} bytes)"
            )

    run_with_handlers(
        _act,
        cli_command="media download",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
@spends_credits(False)
@click.command("rename")
@click.argument("media_id", metavar="MEDIA_ID")
@click.argument("new_title", metavar="NEW_TITLE")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the media item.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def rename_subcommand(
    media_id: str,
    new_title: str,
    project_id: str,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Rename a remote media item on flow.google.com."""
    clean_id = _require_non_blank(media_id, param_hint="MEDIA_ID")
    clean_title = _require_non_blank(new_title, param_hint="NEW_TITLE")
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)

    async def _act() -> None:
        res = await lumen_media.rename_remote_media(provider_dir, clean_id, project_id, clean_title)
        _emit_update_result(
            res,
            profile_name=profile_name,
            action="rename",
            output_format=output_format,
            is_json=is_json,
        )

    run_with_handlers(
        _act,
        cli_command="media rename",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
def _run_favorite_toggle(
    media_id: str,
    project_id: str,
    profile: str | None,
    *,
    favorited: bool,
    output_format: str,
    as_json: bool,
) -> None:
    clean_id = _require_non_blank(media_id, param_hint="MEDIA_ID")
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)
    action = "favorite" if favorited else "unfavorite"

    async def _act() -> None:
        res = await lumen_media.set_favorite_remote_media(
            provider_dir, clean_id, project_id, favorited=favorited
        )
        _emit_update_result(
            res,
            profile_name=profile_name,
            action=action,
            output_format=output_format,
            is_json=is_json,
        )

    run_with_handlers(
        _act,
        cli_command=f"media {action}",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
@spends_credits(False)
@click.command("favorite")
@click.argument("media_id", metavar="MEDIA_ID")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the media item.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def favorite_subcommand(
    media_id: str,
    project_id: str,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Mark a remote media item as favorite on flow.google.com."""
    _run_favorite_toggle(
        media_id,
        project_id,
        profile,
        favorited=True,
        output_format=output_format,
        as_json=as_json,
    )


# This is made by Lumen.
@spends_credits(False)
@click.command("unfavorite")
@click.argument("media_id", metavar="MEDIA_ID")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the media item.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def unfavorite_subcommand(
    media_id: str,
    project_id: str,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Remove favorite mark from a remote media item on flow.google.com."""
    _run_favorite_toggle(
        media_id,
        project_id,
        profile,
        favorited=False,
        output_format=output_format,
        as_json=as_json,
    )


# This is made by Lumen.
@spends_credits(False)
@click.command("rm")
@click.argument("media_id", metavar="MEDIA_ID")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the media item.",
)
@click.option(
    "-y",
    "--yes",
    is_flag=True,
    default=False,
    help="Confirm permanent deletion without an interactive prompt.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def rm_subcommand(
    media_id: str,
    project_id: str,
    yes: bool,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Permanently delete a media item on flow.google.com (cannot be undone)."""
    clean_id = _require_non_blank(media_id, param_hint="MEDIA_ID")
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)
    _confirm_destructive(
        f"Permanently delete media {clean_id} in project {project_id} (profile: {profile_name})? "
        "This cannot be undone.",
        detail="--yes is required when running non-interactively to permanently delete media.",
        yes=yes,
        is_json=is_json,
    )

    async def _act() -> None:
        res = await lumen_media.delete_remote_media(provider_dir, clean_id, project_id)
        mid = res.deleted_media_ids[0] if res.deleted_media_ids else clean_id
        wf_id = res.deleted_workflow_ids[0] if res.deleted_workflow_ids else ""
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    "media_id": mid,
                    "workflow_id": wf_id,
                    "project_id": project_id,
                    "profile": profile_name,
                    "deleted": True,
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            click.echo(mid)
        else:
            console.print(
                f"[green]Permanently deleted media[/green] [bold]{mid}[/bold] "
                f"from project {project_id}."
            )

    run_with_handlers(
        _act,
        cli_command="media rm",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
@spends_credits(False)
@click.command("empty-trash")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID whose trash bin will be emptied.",
)
@click.option(
    "-y",
    "--yes",
    is_flag=True,
    default=False,
    help="Confirm emptying the project trash bin without an interactive prompt.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def empty_trash_subcommand(
    project_id: str,
    yes: bool,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Permanently delete all trashed media in a Flow project (cannot be undone)."""
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)
    _confirm_destructive(
        f"Permanently delete all trashed media in project {project_id} (profile: {profile_name})? "
        "This cannot be undone.",
        detail="--yes is required when running non-interactively to empty Flow's trash bin.",
        yes=yes,
        is_json=is_json,
    )

    async def _act() -> None:
        res = await lumen_media.empty_trash_remote_media(provider_dir, project_id)
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    **res.to_dict(),
                    "profile": profile_name,
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            for mid in res.deleted_media_ids:
                click.echo(mid)
        else:
            console.print(
                f"[green]Emptied trash[/green] in project [bold]{project_id}[/bold] "
                f"({res.deleted_count} item(s) permanently deleted)."
            )

    run_with_handlers(
        _act,
        cli_command="media empty-trash",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
def register_lumen_media_commands(group: click.Group) -> None:
    """Attach Lumen remote media library commands onto ``gflow media``."""
    group.add_command(list_subcommand)
    group.add_command(download_subcommand)
    group.add_command(rename_subcommand)
    group.add_command(favorite_subcommand)
    group.add_command(unfavorite_subcommand)
    group.add_command(rm_subcommand)
    group.add_command(empty_trash_subcommand)
