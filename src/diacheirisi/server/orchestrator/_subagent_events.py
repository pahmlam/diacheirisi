"""Native subagent item extraction, child thread tracking, and usage_scope assignment."""

from __future__ import annotations

from datetime import datetime

from diacheirisi.codex_adapter._wire import (
    extract_collab_agent_tool_call,
    extract_subagent_activity,
)
from diacheirisi.codex_adapter.protocol import RuntimeEvent
from diacheirisi.core.scheduler import ActiveAttemptInfo
from diacheirisi.schemas.enums import Severity, UsageScopeKind
from diacheirisi.schemas.events import EventScope
from diacheirisi.server.orchestrator.usage_service import UsageService
from diacheirisi.server.sse import EventBroker
from diacheirisi.store.database import Database
from diacheirisi.store.repos.external_sessions import ExternalSessionRepository
from diacheirisi.store.repos.runtime import RuntimeRepository, ThreadRecord
from diacheirisi.store.repos.usage import UsageRepository


async def process_native_subagent_item(
    *,
    event: RuntimeEvent,
    item_obj: dict[str, object],
    item_type: str,
    thread_rec: ThreadRecord,
    scope: EventScope,
    host_id: str,
    db: Database,
    runtime_repo: RuntimeRepository,
    external_repo: ExternalSessionRepository | None,
    usage_repo: UsageRepository | None,
    usage_service: UsageService,
    broker: EventBroker,
    active_native_children: dict[str, ActiveAttemptInfo],
    provenance_method: str,
) -> None:
    """Persist verified native subagent child threads and assign parent usage_scope."""
    if item_type == "subAgentActivity":
        sig = extract_subagent_activity(item_obj)
        if sig is None:
            return
        async with db.write_tx() as tx:
            child_thread = await runtime_repo.upsert_thread(
                tx,
                runtime_host_ref=host_id,
                account_scope=thread_rec.account_scope,
                codex_thread_id=sig.agent_thread_id,
                origin="MANAGED",
                ownership="MANAGED",
                parent_thread_id=thread_rec.id,
                agent_path=sig.agent_path,
                depth=thread_rec.depth + 1,
                parent_relation_source="subAgentActivity",
                freshness_at=event.received_at,
                completeness="complete",
                usage_scope="self_only",
                now=event.received_at,
            )
            env = await broker.emit_in_tx(
                tx,
                event_type=f"runtime.subagent.{sig.kind}",
                source="codex_adapter",
                scope=scope.model_copy(update={"thread_id": child_thread.id}),
                payload={
                    "parentThreadId": thread_rec.id,
                    "childThreadId": child_thread.id,
                    "agentThreadId": sig.agent_thread_id,
                    "agentPath": sig.agent_path,
                    "kind": sig.kind,
                    "model": sig.model,
                    "reasoningEffort": sig.reasoning_effort,
                },
                severity=Severity.INFO,
                provenance_method=provenance_method,
                confidence="reported",
            )
        if env is not None:
            broker.publish_envelope(env)

        if sig.kind in {"started", "interacted"}:
            active_native_children[sig.agent_thread_id] = ActiveAttemptInfo(
                attempt_id=f"sub:{sig.agent_thread_id}",
                task_id=scope.task_id or "",
                project_id=scope.project_id or "",
                run_id=scope.run_id or "",
                profile_id="native_child",
                kind="native_child",
                parent_thread_id=thread_rec.id,
            )
        elif sig.kind in {"completed", "interrupted"}:
            active_native_children.pop(sig.agent_thread_id, None)
            await _reconcile_parent_scope_after_child(
                parent_thread_id=thread_rec.id,
                child_thread_id=child_thread.id,
                item_obj=item_obj,
                db=db,
                external_repo=external_repo,
                usage_repo=usage_repo,
                usage_service=usage_service,
                now=event.received_at,
            )
        return

    if item_type == "collabAgentToolCall":
        collab = extract_collab_agent_tool_call(item_obj)
        if collab is None or not collab.receiver_thread_ids:
            # AC-05 / AC-53: unverified delegated work marks parent partial + unknown_overlap.
            if external_repo is not None:
                async with db.write_tx() as tx:
                    await external_repo.update_thread_subagent_metadata(
                        tx,
                        thread_rec.id,
                        completeness="partial",
                        usage_scope=UsageScopeKind.UNKNOWN_OVERLAP.value,
                        freshness_at=event.received_at,
                        now=event.received_at,
                    )
            await usage_service.mark_thread_usage_scope(
                thread_rec.id,
                UsageScopeKind.UNKNOWN_OVERLAP,
                reason="unobserved delegated work",
            )
            return

        child_ids: list[str] = []
        async with db.write_tx() as tx:
            for idx, receiver_tid in enumerate(collab.receiver_thread_ids, start=1):
                child = await runtime_repo.upsert_thread(
                    tx,
                    runtime_host_ref=host_id,
                    account_scope=thread_rec.account_scope,
                    codex_thread_id=receiver_tid,
                    origin="MANAGED",
                    ownership="MANAGED",
                    parent_thread_id=thread_rec.id,
                    agent_path=f"{thread_rec.agent_path or 'root'}/collab-{idx}",
                    depth=thread_rec.depth + 1,
                    parent_relation_source="collabAgentToolCall",
                    freshness_at=event.received_at,
                    completeness="complete",
                    usage_scope="self_only",
                    now=event.received_at,
                )
                child_ids.append(child.id)
            env = await broker.emit_in_tx(
                tx,
                event_type="runtime.subagent.collab",
                source="codex_adapter",
                scope=scope,
                payload={
                    "parentThreadId": thread_rec.id,
                    "childThreadIds": child_ids,
                    "receiverThreadIds": list(collab.receiver_thread_ids),
                    "tool": collab.tool,
                    "status": collab.status,
                },
                severity=Severity.INFO,
                provenance_method=provenance_method,
                confidence="reported",
            )
        if env is not None:
            broker.publish_envelope(env)

        lowered_status = collab.status.lower()
        for receiver_tid in collab.receiver_thread_ids:
            if lowered_status in {"inprogress", "started", "running"}:
                active_native_children[receiver_tid] = ActiveAttemptInfo(
                    attempt_id=f"sub:{receiver_tid}",
                    task_id=scope.task_id or "",
                    project_id=scope.project_id or "",
                    run_id=scope.run_id or "",
                    profile_id="native_child",
                    kind="native_child",
                    parent_thread_id=thread_rec.id,
                )
            elif lowered_status in {"completed", "failed", "interrupted"}:
                active_native_children.pop(receiver_tid, None)

        if lowered_status in {"completed", "failed", "interrupted"}:
            for cid in child_ids:
                await _reconcile_parent_scope_after_child(
                    parent_thread_id=thread_rec.id,
                    child_thread_id=cid,
                    item_obj=item_obj,
                    db=db,
                    external_repo=external_repo,
                    usage_repo=usage_repo,
                    usage_service=usage_service,
                    now=event.received_at,
                )


async def _reconcile_parent_scope_after_child(
    *,
    parent_thread_id: str,
    child_thread_id: str,
    item_obj: dict[str, object],
    db: Database,
    external_repo: ExternalSessionRepository | None,
    usage_repo: UsageRepository | None,
    usage_service: UsageService,
    now: datetime,
) -> None:
    """Tag parent includes_descendants when child emits no separate usage or roll-up signaled."""
    explicit_scope = item_obj.get("usageScope")
    includes_flag = bool(item_obj.get("includesDescendants", False))
    child_usages = (
        await usage_repo.list_turn_usage(thread_id=child_thread_id)
        if usage_repo is not None
        else []
    )
    if explicit_scope == UsageScopeKind.UNKNOWN_OVERLAP.value:
        target_scope = UsageScopeKind.UNKNOWN_OVERLAP
    elif (
        includes_flag
        or explicit_scope == UsageScopeKind.INCLUDES_DESCENDANTS.value
        or not child_usages
    ):
        target_scope = UsageScopeKind.INCLUDES_DESCENDANTS
    else:
        return

    if external_repo is not None:
        async with db.write_tx() as tx:
            await external_repo.update_thread_subagent_metadata(
                tx,
                parent_thread_id,
                usage_scope=target_scope.value,
                freshness_at=now,
                now=now,
            )
    await usage_service.mark_thread_usage_scope(parent_thread_id, target_scope)
