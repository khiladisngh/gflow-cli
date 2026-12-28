"""Shared Windows-safe console and confirmation helpers for Lumen CLI modules.

# This is made by Lumen.
"""

from __future__ import annotations

import sys
from collections.abc import Callable
from typing import NoReturn

import click

from gflow_cli import json_output
from gflow_cli.errors import ProblemDetails


def is_interactive() -> bool:
    """Return True only when stdin is an actual interactive terminal (Windows NUL-safe)."""
    if not sys.stdin.isatty():
        return False
    if sys.platform == "win32":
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


def require_non_blank(value: str, *, param_hint: str) -> str:
    """Strip ``value`` or raise ``click.BadParameter`` when empty/blank."""
    cleaned = value.strip()
    if not cleaned:
        raise click.BadParameter(f"{param_hint} must not be empty or blank.", param_hint=param_hint)
    return cleaned


def safe_console_text(text: str) -> str:
    """Keep Rich console output safe on legacy Windows codecs such as cp1252."""
    encoding = getattr(sys.stdout, "encoding", None) or "utf-8"
    try:
        text.encode(encoding)
        return text
    except (UnicodeEncodeError, LookupError):
        return text.encode("ascii", errors="ignore").decode("ascii").strip()


def confirm_destructive(
    prompt: str,
    *,
    detail: str,
    yes: bool,
    is_json: bool,
    interactive_fn: Callable[[], bool] | None = None,
) -> None:
    """Require ``--yes`` non-interactively or prompt on a real interactive console."""
    if yes:
        return
    check = interactive_fn if interactive_fn is not None else is_interactive
    if not check():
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


def reject_usage(detail: str, *, is_json: bool) -> NoReturn:
    """Emit a structured invalid-arguments response (JSON or stderr) and exit 2."""
    if is_json:
        problem = ProblemDetails(
            type="https://gflow-cli.dev/errors/invalid-arguments",
            title="Invalid arguments",
            status=400,
            detail=detail,
            charged="no",
            next_action="fix_input",
        )
        json_output.emit(dict(problem))
        sys.exit(2)
    click.echo(f"Error: {detail}", err=True)
    sys.exit(2)


__all__ = [
    "confirm_destructive",
    "is_interactive",
    "reject_usage",
    "require_non_blank",
    "safe_console_text",
]
