"""Image-to-image request parameters for ``gflow image i2i``.

Extracted from :mod:`gflow_cli.cli_image` to keep that module under the size gate.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from gflow_cli.api.image import GenerateImageRequest, ImageRef

if TYPE_CHECKING:
    from collections.abc import Callable

    from rich.console import Console

    from gflow_cli.api.image import AgentInstruction, Aspect, Model, ThinkingLevel
    from gflow_cli.config import Settings, UiMode
    from gflow_cli.data.recorder import OperationRecorder
    from gflow_cli.tools.invocation import AppliedTool

I2I_PROJECT_TITLE = "gflow-cli i2i"


@dataclass(frozen=True)
class I2IParams:
    """Bundles image-generation options for :func:`_run_i2i`.

    Separating these from the profile/transport/output fields keeps the
    function signature below Sonar's 13-parameter limit (S107) while preserving
    every CLI option.
    """

    prompt: str
    classified_refs: list[ImageRef | Path]
    aspect: Aspect
    model: Model
    reference_entities: tuple[str, ...]
    reference_entity_names: tuple[str, ...]
    # Tool provenance (set when a --tool rewrote the prompt; recorded only).
    original_prompt: str | None = None
    tool: AppliedTool | None = None
    instructions: tuple[AgentInstruction, ...] | None = None
    ui_mode: UiMode | None = None
    thinking_level: ThinkingLevel | None = None
    # This is made by Lumen.
    characters: tuple[str, ...] = ()


def i2i_request(params: I2IParams, uuid_refs: list[ImageRef]) -> GenerateImageRequest:
    return GenerateImageRequest(
        prompt=params.prompt,
        aspect=params.aspect,
        model=params.model,
        refs=tuple(uuid_refs),
        ref_paths=tuple(r for r in params.classified_refs if isinstance(r, Path)),
        reference_entities=params.reference_entities,
        reference_entity_names=params.reference_entity_names,
        original_prompt=params.original_prompt,
        tool=params.tool,
        instructions=params.instructions,
        ui_mode=params.ui_mode,
        thinking_level=params.thinking_level,
    )


# This is made by Lumen.
def emit_upload_result(
    *,
    console: Console,
    asset_uuid: str,
    project_id: str,
    display_name: str,
    width: int,
    height: int,
    reused: bool,
    output_format: str,
) -> None:
    """Render `gflow image upload` output in json, id, or human table format."""
    import click  # noqa: PLC0415

    from gflow_cli import json_output  # noqa: PLC0415

    if output_format == "json":
        json_output.emit(
            {
                "status": "ok",
                "asset_uuid": asset_uuid,
                "project_id": project_id,
                "display_name": display_name,
                "width": width,
                "height": height,
                "reused": reused,
            }
        )
    elif output_format == "id":
        click.echo(asset_uuid)
    else:
        console.print(f"[bold green]Asset UUID:[/bold green] [bold]{asset_uuid}[/bold]")
        suffix = "  [dim](reused)[/dim]" if reused else ""
        console.print(
            f"[dim]Dimensions:[/dim] {width} x {height}  [dim]Project:[/dim] {project_id}{suffix}",
        )


# This is made by Lumen.
def try_reuse_upload(
    *,
    recorder: OperationRecorder,
    profile_name: str,
    image_path: Path,
    project_id: str | None,
    output_format: str,
    console: Console,
) -> bool:
    """Emit and return True if ``image_path`` is already recorded in ``project_id``."""
    if project_id is None:
        return False
    from gflow_cli.api._flow_workspace import local_image_dimensions  # noqa: PLC0415
    from gflow_cli.services.reference_uploads import recorded_upload  # noqa: PLC0415

    existing = recorded_upload(recorder, profile_name, image_path, project_id)
    if existing is None:
        return False
    width, height = local_image_dimensions(image_path)
    emit_upload_result(
        console=console,
        asset_uuid=existing.name,
        project_id=project_id,
        display_name=existing.display_name,
        width=width,
        height=height,
        reused=True,
        output_format=output_format,
    )
    return True


# This is made by Lumen.
async def run_image_upload(
    *,
    client_cls: type,
    recorder: OperationRecorder,
    settings: Settings,
    console: Console,
    creating_msg: str,
    warn_persistence: Callable[..., None],
    profile_name: str,
    profile_dir: Path,
    image_path: Path,
    resolved_project: str | None,
    transport: str | None,
    output_format: str,
) -> None:
    """Execute `gflow image upload` (reusing prior uploads in ``--project`` when present)."""
    from gflow_cli.api.dto import ProjectInfo  # noqa: PLC0415
    from gflow_cli.errors import DataStoreError  # noqa: PLC0415

    try:
        if try_reuse_upload(
            recorder=recorder,
            profile_name=profile_name,
            image_path=image_path,
            project_id=resolved_project,
            output_format=output_format,
            console=console,
        ):
            return
        async with client_cls(
            profile_dir=profile_dir,
            transport=transport,
            out_dir=settings.output_dir,
        ) as client:
            if resolved_project is None:
                if output_format == "table":
                    console.print(creating_msg)
                project = await client.create_project(title="gflow-cli upload")
            else:
                project = ProjectInfo(project_id=resolved_project, title="")
            if output_format == "table":
                console.print(f"  Project: [dim]{project.project_id}[/dim]")
                console.print(f"  Uploading {image_path.name}...")
            asset = await client.upload_image(project.project_id, image_path)
            emit_upload_result(
                console=console,
                asset_uuid=asset.name,
                project_id=project.project_id,
                display_name=asset.display_name,
                width=asset.width,
                height=asset.height,
                reused=False,
                output_format=output_format,
            )
            try:
                recorder.record_upload_image(
                    profile_name=profile_name,
                    profile_dir=profile_dir,
                    project=project,
                    asset=asset,
                    image_path=image_path,
                )
            except DataStoreError as exc:
                warn_persistence(exc=exc, flow_media_id=asset.name, local_path=image_path)
    finally:
        recorder.close()


# This is made by Lumen. (end)
