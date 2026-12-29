"""Backup, retention prune, scoped data export, and diagnostic setup routes (WS-4)."""

from __future__ import annotations

from pathlib import Path

from fastapi import APIRouter, Depends, Query, Request, Response

from diacheirisi.core.retention import RetentionPolicy
from diacheirisi.schemas.api import (
    BackupListResponse,
    BackupRecordView,
    CreateBackupRequest,
    DataExportRequest,
    DataExportResponse,
    RetentionPruneRequest,
    RetentionSummaryView,
    SetupStatusResponse,
)
from diacheirisi.server.context import get_ctx, idempotent_mutation, require_actor
from diacheirisi.server.daemon import resolve_storage_paths
from diacheirisi.store._row_decode import ms_to_dt, row_int, row_str
from diacheirisi.store.backup import create_backup, diagnose_sqlite_integrity

router = APIRouter(tags=["backup-retention"])


@router.get("/backups", response_model=BackupListResponse)
async def list_backups(
    request: Request,
    limit: int = Query(default=100, ge=1, le=500),
    _actor: str = Depends(require_actor),
) -> BackupListResponse:
    """List recorded SQLite and artifact backup bundles ordered newest-first."""
    ctx = get_ctx(request)
    rows = await ctx.db.fetch_all(
        """
        SELECT id, backup_path, manifest_sha256, db_sha256, schema_version,
               artifact_count, total_bytes, created_by, created_at_ms
          FROM backup_records
         ORDER BY created_at_ms DESC, id DESC
         LIMIT ?
        """,
        (limit,),
    )
    records = tuple(
        BackupRecordView(
            id=row_str(row, "id"),
            backup_path=row_str(row, "backup_path"),
            manifest_sha256=row_str(row, "manifest_sha256"),
            db_sha256=row_str(row, "db_sha256"),
            schema_version=row_int(row, "schema_version"),
            artifact_count=row_int(row, "artifact_count"),
            total_bytes=row_int(row, "total_bytes"),
            created_by=row_str(row, "created_by"),
            created_at=ms_to_dt(row_int(row, "created_at_ms")),
        )
        for row in rows
    )
    return BackupListResponse(backups=records)


@router.post("/backups", status_code=201, response_model=BackupRecordView)
async def create_backup_route(
    request: Request,
    body: CreateBackupRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Create a credential-free SQLite + artifact backup bundle with SHA-256 manifest."""
    ctx = get_ctx(request)
    route = "POST:/api/v1/backups"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        db_path, artifacts_dir, _ = resolve_storage_paths(ctx.config, ctx.data_dir)
        out_dir = Path(body.output_dir).expanduser().resolve() if body.output_dir else None
        result = await create_backup(
            db_path=db_path,
            artifacts_dir=artifacts_dir,
            data_dir=ctx.data_dir,
            output_dir=out_dir,
            db=ctx.db,
            audit=ctx.audit,
            actor=actor,
            diacheirisi_version="0.1.0",
        )
        view = BackupRecordView(
            id=result.id,
            backup_path=str(result.backup_dir),
            manifest_sha256=result.manifest_sha256,
            db_sha256=result.manifest.db_sha256,
            schema_version=max(1, result.manifest.db_schema_version),
            artifact_count=result.artifact_count,
            total_bytes=result.total_bytes,
            created_by=actor,
            created_at=result.manifest.created_at,
        )
        return await mut.commit_response(
            status_code=201,
            body_json=view.model_dump_json(by_alias=True),
        )


@router.post("/retention/prune", response_model=RetentionSummaryView)
async def prune_retention_route(
    request: Request,
    body: RetentionPruneRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Preview or execute export-before-prune retention cleanup (AC-36)."""
    ctx = get_ctx(request)
    route = "POST:/api/v1/retention/prune"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        storage_cfg = ctx.config.storage
        policy = RetentionPolicy(
            diagnostics_days=(
                body.diagnostics_days
                if body.diagnostics_days is not None
                else storage_cfg.diagnostics_retention_days
            ),
            event_days=(
                body.event_days if body.event_days is not None else storage_cfg.event_retention_days
            ),
            audit_days=(
                body.audit_days if body.audit_days is not None else storage_cfg.audit_retention_days
            ),
        )
        summary = await ctx.retention_manager.prune(
            policy,
            actor=actor,
            dry_run=body.dry_run,
        )
        if not summary.dry_run and summary.min_retained_seq is not None:
            ctx.broker.set_min_retained_seq(summary.min_retained_seq)
        view = RetentionSummaryView(
            export_path=summary.export_path,
            export_sha256=summary.export_sha256,
            pruned_events=summary.pruned_events,
            pruned_items=summary.pruned_items,
            pruned_diagnostics=summary.pruned_diagnostics,
            pruned_audit_entries=summary.pruned_audit_entries,
            pruned_artifacts=summary.pruned_artifacts,
            preserved_active_count=summary.preserved_active_count,
            min_retained_seq=summary.min_retained_seq,
            dry_run=summary.dry_run,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=view.model_dump_json(by_alias=True),
        )


@router.post("/exports", status_code=201, response_model=DataExportResponse)
async def export_data_route(
    request: Request,
    body: DataExportRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Export redacted telemetry, audit, usage, and gate metadata for a scope to 0600 JSON."""
    ctx = get_ctx(request)
    route = "POST:/api/v1/exports"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        result = await ctx.retention_manager.export_scope(
            actor=actor,
            project_id=body.project_id,
            run_id=body.run_id,
            before_ms=body.before_ms,
        )
        view = DataExportResponse(
            export_path=str(result.export_path),
            sha256=result.sha256,
            size_bytes=result.size_bytes,
            record_counts=result.record_counts,
            created_at=result.created_at,
        )
        return await mut.commit_response(
            status_code=201,
            body_json=view.model_dump_json(by_alias=True),
        )


@router.get("/setup", response_model=SetupStatusResponse)
async def get_setup_diagnostics(request: Request) -> SetupStatusResponse:
    """Return read-only database integrity and setup diagnostics without mutating SQLite."""
    ctx = get_ctx(request)
    db_path, _, _ = resolve_storage_paths(ctx.config, ctx.data_dir)
    diag = (
        ctx.diagnostic_report
        if ctx.diagnostic_report is not None
        else diagnose_sqlite_integrity(db_path, data_dir=ctx.data_dir)
    )
    if ctx.diagnostic_readonly or not diag.healthy:
        reason = (
            "Database integrity check failed; read-only diagnostic mode"
            if not diag.healthy
            else "Read-only diagnostic mode"
        )
        return SetupStatusResponse(
            status="degraded",
            diagnostic_readonly=ctx.diagnostic_readonly,
            setup_reason=reason,
            db_path=str(diag.db_path),
            db_exists=diag.exists,
            db_healthy=diag.healthy,
            schema_version=diag.schema_version,
            integrity_messages=diag.integrity_messages,
            available_backups=tuple(str(p) for p in diag.available_backups),
            detail=diag.detail,
        )

    health = await ctx.runtime_service.health_snapshot()
    return SetupStatusResponse(
        status=health.status,
        diagnostic_readonly=False,
        setup_reason=health.setup_reason,
        db_path=str(diag.db_path),
        db_exists=diag.exists,
        db_healthy=diag.healthy,
        schema_version=diag.schema_version,
        integrity_messages=diag.integrity_messages,
        available_backups=tuple(str(p) for p in diag.available_backups),
        detail=diag.detail,
    )
