"""Lumen account quota & diagnostics subcommand registered on ``gflow credits``.

# This is made by Lumen.

Keeps ``cli_credits.py`` minimal and rebase-friendly by isolating ``gflow credits quotas``
and its Rich table / JSON / ID renderers here.
"""

# This is made by Lumen.
from __future__ import annotations

from typing import Literal, cast

import click
from rich.console import Console
from rich.markup import escape
from rich.table import Table

from gflow_cli import json_output
from gflow_cli._cli_helpers import (
    OutputFormat,
    _make_provider_dir,
    _resolve_profile,
    output_format_option,
    run_with_handlers,
    spends_credits,
)
from gflow_cli.api.transports import lumen_quotas

console = Console()

_REFRESH_HELP = (
    "If the profile is signed out of Flow, renew its session in a headless browser, "
    "then read again. A revoked session still needs `gflow auth login`."
)


def _safe_text(value: str) -> str:
    encoding = console.encoding or "utf-8"
    if encoding.lower().replace("_", "-") in ("utf-8", "utf8"):
        return value
    return value.encode(encoding, errors="ignore").decode(encoding).strip()


def _format_cost(entry: lumen_quotas.ModelQuotaEntry) -> str:
    if entry.min_credits is None or entry.max_credits is None:
        return "unavailable"
    if entry.min_credits == 0 and entry.max_credits == 0:
        return "0 (free)"
    if entry.min_credits == entry.max_credits:
        return str(entry.min_credits)
    return f"{entry.min_credits}-{entry.max_credits}"


def _format_status(entry: lumen_quotas.ModelQuotaEntry) -> str:
    status = entry.operational_status
    if status == "ok":
        return "[green]ok[/green]"
    if status == "degraded":
        return "[yellow]degraded[/yellow]"
    if status == "disabled":
        return "[red]disabled[/red]"
    if status == "unreported":
        return "[dim]-[/dim]"
    return escape(status)


def _format_reset(acct: lumen_quotas.AccountEntitlements) -> str:
    if acct.reset_at is None:
        return "-"
    cadence = f" ({acct.refresh_cadence})" if acct.refresh_cadence else ""
    return f"{acct.reset_at}{cadence}"


def _render_account_summary(snapshot: lumen_quotas.AccountQuotaSnapshot) -> None:
    acct = snapshot.account
    tier_parts = [p for p in (acct.plan_tier, acct.service_tier) if p]
    tier_display = " / ".join(tier_parts) if tier_parts else "-"
    paygate = acct.user_paygate_tier or "-"
    sku_text = str(acct.sku_code) if acct.sku_code is not None else "-"
    sub_text = str(acct.subscription_credits) if acct.subscription_credits is not None else "-"
    top_text = str(acct.top_up_credits) if acct.top_up_credits is not None else "-"

    console.print(f"[bold]Profile:[/bold] {escape(snapshot.profile)}")
    console.print(f"[bold]Google account:[/bold] {escape(snapshot.email or 'unknown')}")
    console.print(
        f"[bold green]Credits:[/bold green] {acct.credits} "
        f"(subscription: {sub_text}, top-up: {top_text})"
    )
    console.print(f"[bold]Reset (UTC):[/bold] {_format_reset(acct)}")
    console.print(f"[bold]Plan / Service tier:[/bold] {escape(tier_display)}")
    console.print(f"[bold]Paygate / SKU code:[/bold] {escape(paygate)} / {sku_text}")
    console.print(
        f"[bold]Entitlements:[/bold] paid={acct.is_paid_subscription}, "
        f"consumer_credits={acct.is_consumer_credits_plan}, "
        f"can_add_credits={acct.can_add_credits}"
    )
    console.print(
        f"[bold]Transport:[/bold] {snapshot.source}"
        + (f" ({escape(snapshot.wire_build)})" if snapshot.wire_build else "")
    )
    console.print(
        f"[bold]Defaults:[/bold] image={escape(snapshot.default_image_model or '-')}, "
        f"video={escape(snapshot.default_video_model or '-')}"
    )


def _render_models_table(
    models: tuple[lumen_quotas.ModelQuotaEntry, ...], *, kind: lumen_quotas.QuotaKind
) -> None:
    title = "Flow models & credit costs" if kind == "all" else f"Flow {kind} models & credit costs"
    table = Table(title=title, show_header=True, header_style="bold cyan")
    table.add_column("Kind")
    table.add_column("Flow key", style="bold")
    table.add_column("CLI model")
    table.add_column("Display name")
    table.add_column("Credits", justify="right")
    table.add_column("Available", justify="center")
    table.add_column("Status")
    table.add_column("Daily quota", justify="right")
    table.add_column("Retires")
    for entry in models:
        avail_label = "[green]yes[/green]" if entry.available else "[red]no[/red]"
        key_label = f"{entry.key} *" if entry.is_default else entry.key
        quota_label = (
            f"{entry.daily_quota_remaining}/{entry.daily_quota_limit}"
            if entry.daily_quota_limit is not None
            else "-"
        )
        table.add_row(
            entry.kind,
            escape(key_label),
            escape(entry.cli_model or "-"),
            escape(_safe_text(entry.display_name)),
            _format_cost(entry),
            avail_label,
            _format_status(entry),
            quota_label,
            entry.retires_on or "-",
        )
    console.print(table)


# This is made by Lumen.
def _emit_quotas(
    snapshot: lumen_quotas.AccountQuotaSnapshot,
    *,
    kind: lumen_quotas.QuotaKind,
    output_format: str,
    is_json: bool,
) -> None:
    if is_json or output_format == OutputFormat.JSON.value:
        json_output.emit(snapshot.to_dict(kind=kind))
        return
    if output_format == OutputFormat.ID.value:
        tier = snapshot.account.plan_tier or snapshot.account.service_tier or "unknown"
        click.echo(f"{snapshot.profile}:{tier}:{snapshot.account.credits}")
        return
    _render_account_summary(snapshot)
    models = snapshot.filtered_models(kind)
    if models:
        _render_models_table(models, kind=kind)
    console.print(f"[dim]Note: {escape(snapshot.diagnostics_note)}[/dim]")


# This is made by Lumen.
@spends_credits(False)
@click.command("quotas")
@click.option("--profile", default=None, help="Profile name (overrides default).")
@click.option("--refresh", is_flag=True, help=_REFRESH_HELP)
@click.option(
    "--kind",
    type=click.Choice(["all", "image", "video"], case_sensitive=False),
    default="all",
    show_default=True,
    help="Filter model entries by media kind.",
)
@output_format_option(default="table", help="Output format (json|table|id).")
def quotas_subcommand(
    profile: str | None,
    refresh: bool,
    kind: str,
    output_format: str = "table",
    as_json: bool = False,
) -> None:
    """Show Flow account entitlements, credit reset time, and per-model costs (0 credits)."""
    kind_norm = cast("Literal['all', 'image', 'video']", kind.lower())
    is_json = as_json or output_format == OutputFormat.JSON.value
    selected = _resolve_profile(profile)
    _make_provider_dir(selected)

    async def _act() -> None:
        snapshot = await lumen_quotas.inspect_account_quotas(selected, refresh=refresh)
        _emit_quotas(snapshot, kind=kind_norm, output_format=output_format, is_json=is_json)

    run_with_handlers(
        _act,
        cli_command="credits quotas",
        as_json=is_json,
        output_format=output_format,
    )


# This is made by Lumen.
def register_lumen_credits_commands(group: click.Group) -> None:
    """Attach Lumen account quota & diagnostics subcommands onto ``gflow credits``."""
    group.add_command(quotas_subcommand)
