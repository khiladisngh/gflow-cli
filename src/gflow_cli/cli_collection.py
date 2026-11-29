"""`gflow collection` command group — remote Flow Collections / Asset Stacks CRUD.

# This is made by Lumen.

Exposes live collection management on ``flow.google.com`` (0 credits):
``list``, ``show``, ``create``, ``rename``, ``add``, ``remove``, and ``rm``.
"""

# This is made by Lumen.
from __future__ import annotations

import sys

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
from gflow_cli.api.transports import lumen_collections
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
def _emit_collections_table(rows: list[lumen_collections.RemoteCollection]) -> None:
    tbl = Table(show_header=True, header_style="bold")
    for col in ("COLLECTION_ID", "NAME", "ITEMS", "PARENT_ID", "CREATED"):
        tbl.add_column(col)
    for item in rows:
        created = item.created_at[:16].replace("T", " ") if item.created_at else "-"
        tbl.add_row(
            item.collection_id,
            escape(item.name or "<unnamed>"),
            str(item.item_count),
            item.parent_id or "-",
            created,
        )
    console.print(tbl)


# This is made by Lumen.
def _emit_collection_detail(detail: lumen_collections.RemoteCollectionDetail) -> None:
    col = detail.collection
    console.print(f"[bold]Collection ID:[/bold] {col.collection_id}")
    console.print(f"[bold]Name:[/bold] {escape(col.name or '<unnamed>')}")
    console.print(f"[bold]Project ID:[/bold] {col.project_id}")
    console.print(f"[bold]Parent ID:[/bold] {col.parent_id or '-'}")
    console.print(f"[bold]Items:[/bold] {col.item_count}")
    if not detail.items and not detail.scenes:
        console.print("[dim](no media items or scenes in this collection)[/dim]")
        return
    if detail.items:
        tbl = Table(show_header=True, header_style="bold")
        for heading in ("MEDIA_ID", "TYPE", "TITLE", "FAV", "DIMS", "CREATED"):
            tbl.add_column(heading)
        for item in detail.items:
            dims = f"{item.width}x{item.height}" if (item.width and item.height) else "-"
            created = item.created_at[:16].replace("T", " ") if item.created_at else "-"
            tbl.add_row(
                item.media_id,
                item.media_type,
                escape(item.title or "<untitled>"),
                "*" if item.is_favorite else "-",
                dims,
                created,
            )
        console.print(tbl)
    # This is made by Lumen.
    if detail.scenes:
        stbl = Table(show_header=True, header_style="bold")
        for heading in ("SCENE_ID", "TITLE", "FAV", "UPDATED"):
            stbl.add_column(heading)
        for sc in detail.scenes:
            updated = str(sc.get("updated_at") or sc.get("created_at") or "")[:16].replace("T", " ")
            stbl.add_row(
                str(sc.get("scene_id") or "-"),
                escape(str(sc.get("title") or "Untitled scene")),
                "*" if sc.get("is_favorited") else "-",
                updated or "-",
            )
        console.print(stbl)


# This is made by Lumen.
@click.group()
def collection() -> None:
    """Manage Flow collections (asset stacks) on flow.google.com."""


# This is made by Lumen.
@spends_credits(False)
@collection.command("list")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID to list collections from.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def list_subcommand(
    project_id: str,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """List all collections in a Flow project on flow.google.com."""
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)

    async def _act() -> None:
        rows = await lumen_collections.list_remote_collections(provider_dir, project_id)
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    "source": "remote",
                    "project_id": project_id,
                    "profile": profile_name,
                    "collections": [row.to_dict() for row in rows],
                    "total": len(rows),
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            for row in rows:
                click.echo(row.collection_id)
        else:
            _emit_collections_table(rows)

    run_with_handlers(
        _act,
        cli_command="collection list",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
@spends_credits(False)
@collection.command("show")
@click.argument("collection_ref", metavar="COLLECTION")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the collection.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def show_subcommand(
    collection_ref: str,
    project_id: str,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Show metadata and contained media items for a Flow collection."""
    clean_ref = _require_non_blank(collection_ref, param_hint="COLLECTION")
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)

    async def _act() -> None:
        detail = await lumen_collections.show_remote_collection(provider_dir, clean_ref, project_id)
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    "source": "remote",
                    "profile": profile_name,
                    "collection": detail.collection.to_dict(),
                    "items": [item.to_dict() for item in detail.items],
                    # This is made by Lumen.
                    "scenes": list(detail.scenes),
                    "total": len(detail.items) + len(detail.scenes),
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            for item in detail.items:
                click.echo(item.media_id)
            # This is made by Lumen.
            for sc in detail.scenes:
                click.echo(str(sc.get("scene_id") or ""))
        else:
            _emit_collection_detail(detail)

    run_with_handlers(
        _act,
        cli_command="collection show",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
@spends_credits(False)
@collection.command("create")
@click.argument("name", metavar="NAME")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID to create the collection in.",
)
@click.option(
    "--item",
    "items",
    multiple=True,
    metavar="ITEM_ID",
    help="Media ID or workflow ID to add into the new collection (repeatable).",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def create_subcommand(
    name: str,
    project_id: str,
    items: tuple[str, ...],
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Create a new collection on flow.google.com (empty or with initial --item IDs)."""
    clean_name = _require_non_blank(name, param_hint="NAME")
    clean_items = [_require_non_blank(item, param_hint="--item") for item in items]
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)

    async def _act() -> None:
        created = await lumen_collections.create_remote_collection(
            provider_dir, project_id, clean_name, item_ids=clean_items
        )
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    **created.to_dict(),
                    "profile": profile_name,
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            click.echo(created.collection_id)
        else:
            console.print(
                f"[green]Created collection[/green] [bold]{escape(created.name)}[/bold] "
                f"({created.collection_id}) with {created.item_count} item(s)."
            )

    run_with_handlers(
        _act,
        cli_command="collection create",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
@spends_credits(False)
@collection.command("rename")
@click.argument("collection_ref", metavar="COLLECTION")
@click.argument("new_name", metavar="NEW_NAME")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the collection.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def rename_subcommand(
    collection_ref: str,
    new_name: str,
    project_id: str,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Rename a collection on flow.google.com."""
    clean_ref = _require_non_blank(collection_ref, param_hint="COLLECTION")
    clean_name = _require_non_blank(new_name, param_hint="NEW_NAME")
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)

    async def _act() -> None:
        renamed = await lumen_collections.rename_remote_collection(
            provider_dir, clean_ref, project_id, clean_name
        )
        if is_json:
            json_output.emit(
                {
                    "status": "ok",
                    "action": "rename",
                    **renamed.to_dict(),
                    "profile": profile_name,
                    "charged": "no",
                }
            )
        elif output_format == OutputFormat.ID.value:
            click.echo(renamed.collection_id)
        else:
            console.print(
                f"[green]Renamed collection[/green] [bold]{renamed.collection_id}[/bold] "
                f"to '[bold]{escape(renamed.name)}[/bold]'."
            )

    run_with_handlers(
        _act,
        cli_command="collection rename",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
@spends_credits(False)
@collection.command("add")
@click.argument("collection_ref", metavar="COLLECTION")
@click.argument("item_ids", metavar="ITEM_ID...", nargs=-1, required=True)
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the collection and items.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def add_subcommand(
    collection_ref: str,
    item_ids: tuple[str, ...],
    project_id: str,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Add or move one or more items into a collection (moves items already in another stack)."""
    clean_ref = _require_non_blank(collection_ref, param_hint="COLLECTION")
    clean_items = [_require_non_blank(item, param_hint="ITEM_ID") for item in item_ids]
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)

    async def _act() -> None:
        res = await lumen_collections.add_items_to_collection(
            provider_dir, clean_ref, clean_items, project_id
        )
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
            for wf_id in res.workflow_ids:
                click.echo(wf_id)
            # This is made by Lumen.
            for scene_id in res.scene_ids:
                click.echo(scene_id)
        else:
            console.print(
                f"[green]Added {res.item_count} item(s)[/green] to collection "
                f"[bold]{escape(res.name)}[/bold] ({res.collection_id})."
            )

    run_with_handlers(
        _act,
        cli_command="collection add",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
@spends_credits(False)
@collection.command("remove")
@click.argument("collection_ref", metavar="COLLECTION")
@click.argument("item_ids", metavar="ITEM_ID...", nargs=-1, required=True)
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the collection and items.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def remove_subcommand(
    collection_ref: str,
    item_ids: tuple[str, ...],
    project_id: str,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Remove items from a collection back to the root project grid without deleting media."""
    clean_ref = _require_non_blank(collection_ref, param_hint="COLLECTION")
    clean_items = [_require_non_blank(item, param_hint="ITEM_ID") for item in item_ids]
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)

    async def _act() -> None:
        res = await lumen_collections.remove_items_from_collection(
            provider_dir, clean_ref, clean_items, project_id
        )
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
            for wf_id in res.workflow_ids:
                click.echo(wf_id)
            # This is made by Lumen.
            for scene_id in res.scene_ids:
                click.echo(scene_id)
        else:
            console.print(
                f"[green]Removed {res.item_count} item(s)[/green] from collection "
                f"[bold]{escape(res.name)}[/bold] ({res.collection_id}) back to project grid."
            )

    run_with_handlers(
        _act,
        cli_command="collection remove",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
@spends_credits(False)
@collection.command("rm")
@click.argument("collection_ref", metavar="COLLECTION")
@click.option(
    "--project",
    "project_id",
    required=True,
    callback=_validate_project_id,
    help="Flow project ID that owns the collection.",
)
@click.option(
    "--delete-items",
    is_flag=True,
    default=False,
    help=(
        "Permanently delete all media items inside the collection instead of ungrouping them "
        "back to the project grid (cannot be undone)."
    ),
)
@click.option(
    "-y",
    "--yes",
    is_flag=True,
    default=False,
    help="Confirm collection deletion without an interactive prompt.",
)
@click.option("--profile", default=None, help="Profile name.")
@output_format_option(default="table", help="Output format (json|table|id).")
def rm_subcommand(
    collection_ref: str,
    project_id: str,
    delete_items: bool,
    yes: bool,
    profile: str | None,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Delete a collection (ungroups items safely by default; --delete-items deletes media)."""
    clean_ref = _require_non_blank(collection_ref, param_hint="COLLECTION")
    is_json = as_json or output_format == OutputFormat.JSON.value
    profile_name = _resolve_profile(profile)
    provider_dir = _make_provider_dir(profile_name)

    if delete_items:
        prompt = (
            f"Permanently delete collection {clean_ref!r} AND ALL contained media in project "
            f"{project_id} (profile: {profile_name})? This cannot be undone."
        )
        detail = (
            "--yes is required when running non-interactively to permanently delete a collection "
            "and its contained items."
        )
    else:
        prompt = (
            f"Delete collection {clean_ref!r} in project {project_id} (profile: {profile_name})? "
            "Contained items will be ungrouped back to the project grid."
        )
        detail = "--yes is required when running non-interactively to delete a collection."

    _confirm_destructive(prompt, detail=detail, yes=yes, is_json=is_json)

    async def _act() -> None:
        res = await lumen_collections.delete_remote_collection(
            provider_dir, clean_ref, project_id, delete_items=delete_items
        )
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
            click.echo(res.collection_id)
        elif res.items_deleted:
            console.print(
                f"[green]Permanently deleted collection[/green] [bold]{escape(res.name)}[/bold] "
                f"({res.collection_id}) and {len(res.deleted_workflow_ids)} contained item(s)."
            )
        else:
            console.print(
                f"[green]Deleted collection[/green] [bold]{escape(res.name)}[/bold] "
                f"({res.collection_id}); ungrouped {len(res.ungrouped_workflow_ids)} item(s) "
                "safely."
            )

    run_with_handlers(
        _act,
        cli_command="collection rm",
        as_json=is_json,
        output_format=output_format,
    )
