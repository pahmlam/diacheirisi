"""Global emergency stop control and layered settings validation/update routes."""

from __future__ import annotations

import platform
from typing import Literal, cast

from fastapi import APIRouter, Depends, Request, Response

from diacheirisi.schemas.api import (
    ConfigDiffItem,
    ControlStateResponse,
    EmergencyStopRequest,
    ReEnableRequest,
    SettingsResponse,
    UpdateSettingsRequest,
    ValidateSettingsRequest,
    ValidateSettingsResponse,
)
from diacheirisi.schemas.config import DiacheirisiConfig, validate_config_dict
from diacheirisi.schemas.enums import CapabilityState, RuntimeHostMode
from diacheirisi.schemas.errors import (
    DiacheirisiError,
    PolicyDeniedError,
    UnsupportedCapabilityError,
)
from diacheirisi.server.context import get_ctx, idempotent_mutation, require_actor
from diacheirisi.server.middleware import parse_if_match_version

router = APIRouter(tags=["control-settings"])

_LOCKED_PREFIXES: tuple[str, ...] = (
    "schemaVersion",
    "server.",
    "storage.",
    "runtime.adapter",
)
_DRAIN_PREFIXES: tuple[str, ...] = ("runtime.", "scheduler.", "workspace.", "multiAgent.")
_HOT_PATHS: frozenset[str] = frozenset(
    {
        "runtime.allowObservedSessions",
        "monitoring.osNotificationsEnabled",
    }
)


def _classify_reload_mode(path: str) -> Literal["hot", "drain", "locked"]:
    """Classify a dotted config path as hot, drain, or locked."""
    if path == "runtime.hostMode":
        return "drain" if platform.system().lower() == "linux" else "locked"
    if path in _HOT_PATHS:
        return "hot"
    if path == "schemaVersion" or path.startswith(_LOCKED_PREFIXES):
        return "locked"
    if path.startswith(_DRAIN_PREFIXES):
        return "drain"
    return "hot"


def _flatten_dict(data: dict[str, object], prefix: str = "") -> dict[str, object]:
    """Flatten nested dictionaries into dotted path mappings for config diffing."""
    flat: dict[str, object] = {}
    for key, val in data.items():
        full_key = f"{prefix}.{key}" if prefix else key
        if isinstance(val, dict):
            typed = cast("dict[object, object]", val)
            flat.update(_flatten_dict({str(k): v for k, v in typed.items()}, full_key))
        else:
            flat[full_key] = val
    return flat


def _deep_merge(base: dict[str, object], patch: dict[str, object]) -> dict[str, object]:
    """Recursively merge patch onto base without mutating inputs."""
    merged: dict[str, object] = dict(base)
    for key, val in patch.items():
        existing = merged.get(key)
        if isinstance(existing, dict) and isinstance(val, dict):
            e_dict = {str(k): v for k, v in cast("dict[object, object]", existing).items()}
            v_dict = {str(k): v for k, v in cast("dict[object, object]", val).items()}
            merged[key] = _deep_merge(e_dict, v_dict)
        else:
            merged[key] = val
    return merged


def diff_configs(current: DiacheirisiConfig, candidate: DiacheirisiConfig) -> list[ConfigDiffItem]:
    """Compute sorted list of ConfigDiffItem between current and candidate configs."""
    cur_flat = _flatten_dict(current.model_dump(by_alias=True, mode="json"))
    new_flat = _flatten_dict(candidate.model_dump(by_alias=True, mode="json"))
    diffs: list[ConfigDiffItem] = []
    for path in sorted(set(cur_flat) | set(new_flat)):
        old_val = cur_flat.get(path)
        new_val = new_flat.get(path)
        if old_val != new_val:
            diffs.append(
                ConfigDiffItem(
                    path=path,
                    old_value=old_val,
                    new_value=new_val,
                    reload_mode=_classify_reload_mode(path),
                )
            )
    return diffs


@router.get("/control/state", response_model=ControlStateResponse)
async def get_control_state(
    request: Request,
    _actor: str = Depends(require_actor),
) -> ControlStateResponse:
    """Return current global emergency stop status."""
    ctx = get_ctx(request)
    state = await ctx.control_service.get_emergency_stop_state()
    return ControlStateResponse(
        emergency_stop_active=state.active,
        updated_at=state.updated_at,
        reason=state.reason,
    )


@router.post("/control/emergency-stop", response_model=ControlStateResponse)
async def emergency_stop(
    request: Request,
    body: EmergencyStopRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Activate persistent global emergency stop and interrupt active turns (AC-32)."""
    ctx = get_ctx(request)
    route = "POST:/api/v1/control/emergency-stop"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        state = await ctx.control_service.activate_emergency_stop(actor=actor, reason=body.reason)
        resp = ControlStateResponse(
            emergency_stop_active=state.active,
            updated_at=state.updated_at,
            reason=state.reason,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.post("/control/re-enable", response_model=ControlStateResponse)
async def re_enable_control(
    request: Request,
    body: ReEnableRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Explicitly clear global emergency stop with audited reason."""
    ctx = get_ctx(request)
    route = "POST:/api/v1/control/re-enable"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay
        state = await ctx.control_service.re_enable(actor=actor, reason=body.reason)
        resp = ControlStateResponse(
            emergency_stop_active=state.active,
            updated_at=state.updated_at,
            reason=state.reason,
        )
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )


@router.get("/settings", response_model=SettingsResponse)
async def get_settings(
    request: Request,
    _actor: str = Depends(require_actor),
) -> SettingsResponse:
    """Return effective global settings and current optimistic revision."""
    ctx = get_ctx(request)
    snap = await ctx.settings_repo.get_global_config()
    return SettingsResponse(revision=snap.revision, config=snap.config)


@router.post("/settings/validate", response_model=ValidateSettingsResponse)
async def validate_settings(
    request: Request,
    body: ValidateSettingsRequest,
    _actor: str = Depends(require_actor),
) -> ValidateSettingsResponse:
    """Side-effect-free validation and diff classification for proposed settings."""
    ctx = get_ctx(request)
    snap = await ctx.settings_repo.get_global_config()
    merged = _deep_merge(snap.config.model_dump(by_alias=True, mode="python"), body.config)
    try:
        candidate = validate_config_dict(merged)
    except DiacheirisiError as exc:
        raw_errors = exc.details.get("errors", [])
        fallback_err: dict[str, object] = {"path": "", "message": exc.message}
        errors_tuple: tuple[dict[str, object], ...] = (
            tuple(cast("list[dict[str, object]]", raw_errors))
            if isinstance(raw_errors, list)
            else (fallback_err,)
        )
        return ValidateSettingsResponse(valid=False, errors=errors_tuple, diffs=())
    diffs = diff_configs(snap.config, candidate)
    return ValidateSettingsResponse(valid=True, errors=(), diffs=tuple(diffs))


@router.patch("/settings", response_model=SettingsResponse)
async def update_settings(
    request: Request,
    body: UpdateSettingsRequest,
    actor: str = Depends(require_actor),
) -> Response:
    """Validate and persist global settings with optimistic revision locking."""
    ctx = get_ctx(request)
    route = "PATCH:/api/v1/settings"
    async with idempotent_mutation(request, actor=actor, route=route) as mut:
        if mut.replay is not None:
            return mut.replay

        expected_rev = parse_if_match_version(request)
        snap = await ctx.settings_repo.get_global_config()
        merged = _deep_merge(snap.config.model_dump(by_alias=True, mode="python"), body.config)
        candidate = validate_config_dict(merged)
        diffs = diff_configs(snap.config, candidate)
        if (
            any(d.path == "runtime.hostMode" for d in diffs)
            and candidate.runtime.host_mode is RuntimeHostMode.DETACHED_SOCKET
        ):
            caps = ctx.runtime_service.capabilities
            entry = caps.entries.get("host.detachedSocket") if caps is not None else None
            if entry is None or entry.state is not CapabilityState.SUPPORTED:
                raise UnsupportedCapabilityError(
                    "host.detachedSocket is not supported on this host",
                    details={"capability": "host.detachedSocket"},
                )
        locked = [d.path for d in diffs if d.reload_mode == "locked"]
        if locked:
            raise PolicyDeniedError(
                f"Locked settings cannot be modified at runtime: {', '.join(locked)}",
                details={"lockedPaths": locked},
            )

        async with ctx.db.write_tx() as tx:
            saved = await ctx.settings_repo.save_global_config(
                tx, candidate, expected_revision=expected_rev, updated_by=actor
            )
            await ctx.audit.append(
                tx,
                actor=actor,
                action="settings.update",
                target="global",
                reason=body.reason or f"Updated {len(diffs)} config fields",
            )
        ctx.config = saved.config
        ctx.runtime_service.update_config(saved.config)
        resp = SettingsResponse(revision=saved.revision, config=saved.config)
        return await mut.commit_response(
            status_code=200,
            body_json=resp.model_dump_json(by_alias=True),
        )
