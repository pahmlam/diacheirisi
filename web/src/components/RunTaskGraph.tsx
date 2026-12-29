import '@xyflow/react/dist/style.css';

import {
    Controls,
    type Edge,
    Handle,
    type Node,
    type NodeProps,
    type OnNodesChange,
    Position,
    ReactFlow,
} from '@xyflow/react';
import ELK from 'elkjs/lib/elk.bundled.js';
import { type ReactElement, useCallback, useEffect, useMemo, useState } from 'react';

import { formatTokenCount } from '../lib/format';
import {
    type IntegrationSnapshotView,
    type RunTaskDetail,
    type TaskDependencyView,
} from '../lib/types';
import { StateGlyph } from './StateGlyph';

const elk = new ELK();

interface TaskNodeData extends Record<string, unknown> {
    task: RunTaskDetail;
    predecessors: Array<{ label: string; condition: string; satisfied: boolean }>;
    selected: boolean;
    onSelect: (taskId: string) => void;
}

interface SnapshotNodeData extends Record<string, unknown> {
    snapshot: IntegrationSnapshotView;
    label: string;
    upstreamLabel: string;
}

type TaskFlowNode = Node<TaskNodeData, 'taskNode'>;
type SnapshotFlowNode = Node<SnapshotNodeData, 'snapshotNode'>;
type GraphFlowNode = TaskFlowNode | SnapshotFlowNode;

// Summarizes non-stale gate results for display inside a task graph node.
function summarizeGates(task: RunTaskDetail): string {
    const activeGates = task.gateRuns.filter((g) => !g.stale);
    if (activeGates.length === 0) {
        return task.gates.length > 0 ? `gates 0/${String(task.gates.length)}` : 'no gates';
    }
    const passed = activeGates.filter((g) => g.result === 'PASS' || g.result === 'WAIVED').length;
    const hasFail = activeGates.some(
        (g) => g.result === 'FAIL' || g.result === 'ERROR' || g.result === 'UNKNOWN',
    );
    if (hasFail) {
        return `gates ${String(passed)}/${String(activeGates.length)} FAIL`;
    }
    return `gates ${String(passed)}/${String(activeGates.length)} PASS`;
}

// Formats a canonical set key of sorted task IDs for matching code dependencies to snapshots.
function upstreamKey(taskIds: readonly string[]): string {
    return [...taskIds].sort().join('|');
}

// Maps snapshot state to concise display label matching RunControl.dc.html.
function formatSnapshotStateLabel(state: IntegrationSnapshotView['state']): string {
    switch (state) {
        case 'READY':
            return 'PASS';
        case 'BUILDING':
            return 'BUILDING';
        case 'FAILED':
            return 'FAILED';
        case 'CONFLICT':
            return 'CONFLICT';
        case 'STALE':
            return 'STALE';
    }
}

// Renders a custom monochrome terminal task node inside the React Flow DAG canvas.
function TaskNode({ data }: NodeProps<TaskFlowNode>): ReactElement {
    const { task, predecessors, selected, onSelect } = data;
    const isRunning =
        task.status === 'RUNNING' || task.status === 'VALIDATING' || task.status === 'REVIEWING';
    const isMuted = task.status === 'PENDING' || task.status === 'SKIPPED';
    const isStale = task.status === 'STALE' || Boolean(task.affectedAttemptId);
    const nodeClass = [
        'dc-task-node',
        selected
            ? 'dc-task-node-selected'
            : isRunning
              ? 'dc-task-node-running'
              : isMuted
                ? 'dc-task-node-muted'
                : '',
    ]
        .filter(Boolean)
        .join(' ');

    const attemptLabel = task.activeAttempt
        ? `a${String(task.activeAttempt.attemptNo)}`
        : `a${String(task.attemptsUsed)}`;
    const turnLabel = task.activeAttempt?.activeTurnId ?? 'idle';

    return (
        <button
            type="button"
            className={nodeClass}
            onClick={() => {
                onSelect(task.id);
            }}
            aria-pressed={selected}
            aria-label={`Select task ${task.logicalKey ?? task.title}`}
        >
            <Handle type="target" position={Position.Left} />
            <div>
                <StateGlyph state={task.status} label={task.logicalKey ?? task.title} />
            </div>
            {task.logicalKey && task.logicalKey !== task.title ? (
                <div className="dc-dim">{task.title}</div>
            ) : null}
            <div className="dc-dim">
                {task.type} · {attemptLabel} · {turnLabel}
            </div>
            {predecessors.map((pred) => (
                <div key={`${pred.label}-${pred.condition}`} className="dc-dim">
                    ← {pred.label} [{pred.condition}]
                </div>
            ))}
            {isStale || task.blockingReasons.length > 0 ? (
                <div className="dc-flex-row dc-gap-4 dc-mt-4">
                    {isStale ? (
                        <span className={selected ? 'dc-badge-inverse' : 'dc-badge-accent'}>
                            ◌ STALE
                        </span>
                    ) : null}
                    {task.blockingReasons.map((reason) => (
                        <span
                            key={reason}
                            className={selected ? 'dc-badge-inverse' : 'dc-badge-accent'}
                        >
                            ◌ {reason}
                        </span>
                    ))}
                </div>
            ) : null}
            <div className="dc-mt-4">
                <span className="dc-badge">{summarizeGates(task)}</span>
            </div>
            <Handle type="source" position={Position.Right} />
        </button>
    );
}

// Renders a dashed-border intermediate integration snapshot node inside the React Flow DAG canvas.
function SnapshotNode({ data }: NodeProps<SnapshotFlowNode>): ReactElement {
    const { snapshot, label, upstreamLabel } = data;
    const sha7 = snapshot.snapshotSha ? snapshot.snapshotSha.slice(0, 7) : 'pending';
    const stateLabel = formatSnapshotStateLabel(snapshot.state);
    const nodeClass = [
        'dc-snapshot-node',
        snapshot.state === 'CONFLICT' || snapshot.state === 'FAILED'
            ? 'dc-snapshot-node-conflict'
            : snapshot.state === 'STALE'
              ? 'dc-snapshot-node-stale'
              : '',
    ]
        .filter(Boolean)
        .join(' ');

    return (
        <div className={nodeClass} aria-label={`Integration snapshot ${label}`}>
            <Handle type="target" position={Position.Left} />
            <div>
                {label} · {sha7}
            </div>
            <div className="dc-dim">
                base + {upstreamLabel} · {stateLabel}
            </div>
            <Handle type="source" position={Position.Right} />
        </div>
    );
}

const NODE_TYPES = {
    taskNode: TaskNode,
    snapshotNode: SnapshotNode,
};

export interface RunTaskGraphProps {
    tasks: readonly RunTaskDetail[];
    edges: readonly TaskDependencyView[];
    snapshots?: readonly IntegrationSnapshotView[];
    selectedTaskId: string | null;
    onSelectTask: (taskId: string) => void;
}

// Renders the DAG task graph (React Flow + ELK) with snapshot nodes and a list toggle.
export function RunTaskGraph({
    tasks,
    edges,
    snapshots = [],
    selectedTaskId,
    onSelectTask,
}: RunTaskGraphProps): ReactElement {
    const [viewMode, setViewMode] = useState<'graph' | 'list'>('graph');
    const [positions, setPositions] = useState<Record<string, { x: number; y: number }>>({});
    const [measuredById, setMeasuredById] = useState<
        Record<string, { width?: number; height?: number }>
    >({});

    // Captures DOM-measured node dimensions from React Flow so controlled nodes stay visible and render edges.
    const handleNodesChange: OnNodesChange<GraphFlowNode> = useCallback((changes) => {
        const dimChanges = changes.getByType('dimensions');
        if (dimChanges.length === 0) {
            return;
        }
        setMeasuredById((prev) => {
            let updated: Record<string, { width?: number; height?: number }> | null = null;
            for (const change of dimChanges) {
                if (change.dimensions !== undefined) {
                    updated ??= { ...prev };
                    updated[change.id] = change.dimensions;
                }
            }
            return updated ?? prev;
        });
    }, []);

    const taskById = useMemo(() => {
        const map = new Map<string, RunTaskDetail>();
        for (const t of tasks) {
            map.set(t.id, t);
        }
        return map;
    }, [tasks]);

    // Computes React Flow edges, routing condition='code' edges through matching snapshot nodes.
    const { flowEdges, snapshotLayoutEdges } = useMemo(() => {
        const snapByUpKey = new Map<string, IntegrationSnapshotView>();
        for (const snap of snapshots) {
            const key = upstreamKey(snap.upstreamTaskIds);
            const existing = snapByUpKey.get(key);
            if (
                existing === undefined ||
                snap.state === 'READY' ||
                existing.state === 'STALE' ||
                existing.state === 'FAILED' ||
                existing.state === 'CONFLICT'
            ) {
                snapByUpKey.set(key, snap);
            }
        }

        const codeEdgesByTask = new Map<string, TaskDependencyView[]>();
        for (const edge of edges) {
            if (edge.condition === 'code') {
                const list = codeEdgesByTask.get(edge.taskId) ?? [];
                list.push(edge);
                codeEdgesByTask.set(edge.taskId, list);
            }
        }

        const wiredSnapIds = new Set<string>();
        const builtEdges: Edge[] = [];
        const layoutPairs: Array<{ id: string; source: string; target: string }> = [];

        for (const edge of edges) {
            const pred = taskById.get(edge.predecessorId);
            const stateLabel = edge.satisfied
                ? 'accepted'
                : pred?.status === 'STALE'
                  ? 'stale'
                  : 'missing';

            if (edge.condition === 'code') {
                const taskCodeDeps = codeEdgesByTask.get(edge.taskId) ?? [];
                const snap = snapByUpKey.get(upstreamKey(taskCodeDeps.map((d) => d.predecessorId)));
                if (snap !== undefined) {
                    const snapNodeId = `snap-node-${snap.id}`;
                    const upEdgeId = `${edge.predecessorId}->${snapNodeId}`;
                    if (!builtEdges.some((e) => e.id === upEdgeId)) {
                        builtEdges.push({
                            id: upEdgeId,
                            source: edge.predecessorId,
                            target: snapNodeId,
                            label: '[code]',
                            style: { strokeDasharray: '4 4' },
                        });
                        layoutPairs.push({
                            id: upEdgeId,
                            source: edge.predecessorId,
                            target: snapNodeId,
                        });
                    }
                    const downEdgeId = `${snapNodeId}->${edge.taskId}`;
                    if (!builtEdges.some((e) => e.id === downEdgeId)) {
                        builtEdges.push({
                            id: downEdgeId,
                            source: snapNodeId,
                            target: edge.taskId,
                            label: `[code] · ${formatSnapshotStateLabel(snap.state)}`,
                            style: { strokeDasharray: '4 4' },
                            animated: snap.state === 'BUILDING',
                        });
                        layoutPairs.push({
                            id: downEdgeId,
                            source: snapNodeId,
                            target: edge.taskId,
                        });
                    }
                    wiredSnapIds.add(snap.id);
                    continue;
                }
            }

            builtEdges.push({
                id: edge.id,
                source: edge.predecessorId,
                target: edge.taskId,
                label: `[${edge.condition}] · ${stateLabel}`,
                ...(edge.condition === 'code' ? { style: { strokeDasharray: '4 4' } } : {}),
                animated: !edge.satisfied && pred?.status === 'RUNNING',
            });
            layoutPairs.push({
                id: edge.id,
                source: edge.predecessorId,
                target: edge.taskId,
            });
        }

        // Ensure standalone snapshots (not matched to a downstream task) still connect from upstream.
        for (const snap of snapshots) {
            if (wiredSnapIds.has(snap.id)) {
                continue;
            }
            const snapNodeId = `snap-node-${snap.id}`;
            for (const upId of snap.upstreamTaskIds) {
                if (!taskById.has(upId)) {
                    continue;
                }
                const upEdgeId = `${upId}->${snapNodeId}`;
                builtEdges.push({
                    id: upEdgeId,
                    source: upId,
                    target: snapNodeId,
                    label: '[code]',
                    style: { strokeDasharray: '4 4' },
                });
                layoutPairs.push({ id: upEdgeId, source: upId, target: snapNodeId });
            }
        }

        return { flowEdges: builtEdges, snapshotLayoutEdges: layoutPairs };
    }, [edges, snapshots, taskById]);

    const structureKey = useMemo(
        () =>
            `${tasks.map((t) => t.id).join(',')}|${snapshots.map((s) => s.id).join(',')}|${snapshotLayoutEdges.map((e) => e.id).join(',')}`,
        [tasks, snapshots, snapshotLayoutEdges],
    );

    useEffect(() => {
        let cancelled = false;
        if (tasks.length === 0) {
            return;
        }

        const elkGraph = {
            id: 'root',
            layoutOptions: {
                'elk.algorithm': 'layered',
                'elk.direction': 'RIGHT',
                'elk.spacing.nodeNode': '28',
                'elk.layered.spacing.nodeNodeBetweenLayers': '56',
            },
            children: [
                ...tasks.map((task) => ({
                    id: task.id,
                    width: 228,
                    height: 118,
                })),
                ...snapshots.map((snap) => ({
                    id: `snap-node-${snap.id}`,
                    width: 228,
                    height: 72,
                })),
            ],
            edges: snapshotLayoutEdges.map((edge) => ({
                id: edge.id,
                sources: [edge.source],
                targets: [edge.target],
            })),
        };

        void elk
            .layout(elkGraph)
            .then((result) => {
                if (cancelled) {
                    return;
                }
                const nextPositions: Record<string, { x: number; y: number }> = {};
                for (const child of result.children ?? []) {
                    nextPositions[child.id] = {
                        x: child.x ?? 0,
                        y: child.y ?? 0,
                    };
                }
                setPositions(nextPositions);
            })
            .catch(() => {
                // Fallback grid positions are derived below if ELK fails.
            });

        return () => {
            cancelled = true;
        };
    }, [structureKey, tasks, snapshots, snapshotLayoutEdges]);

    useEffect(() => {
        if (tasks.length === 0) {
            return;
        }

        // Moves task selection up/down via j/k (all views) or arrow keys (list view) without mutating.
        function handleKeyDown(event: KeyboardEvent): void {
            if (event.ctrlKey || event.metaKey || event.altKey) {
                return;
            }
            const target = event.target;
            if (
                target instanceof HTMLInputElement ||
                target instanceof HTMLTextAreaElement ||
                target instanceof HTMLSelectElement ||
                (target instanceof HTMLElement && target.isContentEditable)
            ) {
                return;
            }
            const idx = Math.max(
                0,
                tasks.findIndex((t) => t.id === selectedTaskId),
            );
            if (event.key === 'j' || (viewMode === 'list' && event.key === 'ArrowDown')) {
                event.preventDefault();
                const next = tasks[Math.min(tasks.length - 1, idx + 1)];
                if (next) {
                    onSelectTask(next.id);
                }
            } else if (event.key === 'k' || (viewMode === 'list' && event.key === 'ArrowUp')) {
                event.preventDefault();
                const prev = tasks[Math.max(0, idx - 1)];
                if (prev) {
                    onSelectTask(prev.id);
                }
            }
        }

        window.addEventListener('keydown', handleKeyDown);
        return () => {
            window.removeEventListener('keydown', handleKeyDown);
        };
    }, [viewMode, tasks, selectedTaskId, onSelectTask]);

    const flowNodes: GraphFlowNode[] = useMemo(() => {
        const taskNodes: TaskFlowNode[] = tasks.map((task, idx) => {
            const preds = edges
                .filter((e) => e.taskId === task.id)
                .map((e) => {
                    const pred = taskById.get(e.predecessorId);
                    return {
                        label: pred?.logicalKey ?? pred?.title ?? e.predecessorId,
                        condition: e.condition,
                        satisfied: e.satisfied,
                    };
                });
            const pos = positions[task.id] ?? {
                x: (idx % 4) * 260,
                y: Math.floor(idx / 4) * 140,
            };
            return {
                id: task.id,
                type: 'taskNode',
                position: pos,
                initialWidth: 228,
                initialHeight: 118,
                measured: measuredById[task.id] ?? { width: 228, height: 118 },
                data: {
                    task,
                    predecessors: preds,
                    selected: task.id === selectedTaskId,
                    onSelect: onSelectTask,
                },
            };
        });

        const snapshotNodes: SnapshotFlowNode[] = snapshots.map((snap, idx) => {
            const nodeId = `snap-node-${snap.id}`;
            const upstreamNames = snap.upstreamTaskIds.map(
                (id) => taskById.get(id)?.logicalKey ?? taskById.get(id)?.title ?? id,
            );
            const pos = positions[nodeId] ?? {
                x: (tasks.length + idx) * 260,
                y: 80,
            };
            return {
                id: nodeId,
                type: 'snapshotNode',
                position: pos,
                initialWidth: 228,
                initialHeight: 72,
                measured: measuredById[nodeId] ?? { width: 228, height: 72 },
                data: {
                    snapshot: snap,
                    label: `snap-${String(idx + 1)}`,
                    upstreamLabel: upstreamNames.join(', ') || 'none',
                },
            };
        });

        return [...taskNodes, ...snapshotNodes];
    }, [tasks, snapshots, edges, taskById, positions, measuredById, selectedTaskId, onSelectTask]);

    return (
        <section aria-label="Task graph" className="dc-run-graph-pane">
            <div className="dc-flex-between dc-gap-8">
                <div className="dc-flex-row dc-gap-8">
                    <span className="dc-dim">── task graph ──</span>
                    <button
                        type="button"
                        className={
                            viewMode === 'graph'
                                ? 'dc-btn-primary dc-btn-sm'
                                : 'dc-btn-secondary dc-btn-sm'
                        }
                        onClick={() => {
                            setViewMode('graph');
                        }}
                    >
                        [graph]
                    </button>
                    <button
                        type="button"
                        className={
                            viewMode === 'list'
                                ? 'dc-btn-primary dc-btn-sm'
                                : 'dc-btn-secondary dc-btn-sm'
                        }
                        onClick={() => {
                            setViewMode('list');
                        }}
                    >
                        list
                    </button>
                </div>
                <span className="dc-dim">
                    ✓ done · ● running · ◌ blocked · ○ pending · ‖ stale · ✕ failed
                </span>
            </div>

            {tasks.length === 0 ? (
                <div className="dc-box dc-dim">no tasks in this run.</div>
            ) : viewMode === 'graph' ? (
                <>
                    <div className="dc-graph-canvas">
                        <ReactFlow
                            nodes={flowNodes}
                            edges={flowEdges}
                            nodeTypes={NODE_TYPES}
                            onNodesChange={handleNodesChange}
                            nodesDraggable={false}
                            nodesConnectable={false}
                            onNodeClick={(_event, node) => {
                                if (node.type === 'taskNode') {
                                    onSelectTask(node.id);
                                }
                            }}
                            fitView
                        >
                            <Controls showInteractive={false} />
                        </ReactFlow>
                    </div>
                    <div className="dc-dim dc-text-12">
                        edges: [artifact] needs accepted artifact · [code] runs on integration
                        snapshot · [accepted] needs task completed · [manual] needs user approval ·
                        dashed = snapshot
                    </div>
                </>
            ) : (
                <div className="dc-table-wrap">
                    <table className="dc-table">
                        <thead>
                            <tr>
                                <th>TASK</th>
                                <th>STATE</th>
                                <th>BLOCKED BY</th>
                                <th>DEPS</th>
                                <th>GATES</th>
                                <th className="dc-num">TOKENS</th>
                            </tr>
                        </thead>
                        <tbody>
                            {tasks.map((task) => {
                                const selected = task.id === selectedTaskId;
                                const taskEdges = edges.filter((e) => e.taskId === task.id);
                                return (
                                    <tr
                                        key={task.id}
                                        className={selected ? 'dc-row-selected' : undefined}
                                        onClick={() => {
                                            onSelectTask(task.id);
                                        }}
                                    >
                                        <td>
                                            <button
                                                type="button"
                                                className="dc-nav-context-btn"
                                                onClick={() => {
                                                    onSelectTask(task.id);
                                                }}
                                            >
                                                {task.logicalKey ?? task.title}
                                            </button>
                                        </td>
                                        <td>
                                            <StateGlyph state={task.status} />
                                        </td>
                                        <td>
                                            {task.blockingReasons.length > 0
                                                ? task.blockingReasons.join(' · ')
                                                : '—'}
                                        </td>
                                        <td className="dc-dim">
                                            {taskEdges.length === 0
                                                ? '—'
                                                : taskEdges
                                                      .map((e) => {
                                                          const p = taskById.get(e.predecessorId);
                                                          return `${p?.logicalKey ?? e.predecessorId}[${e.condition}]`;
                                                      })
                                                      .join(', ')}
                                        </td>
                                        <td>{summarizeGates(task)}</td>
                                        <td className="dc-num">
                                            {formatTokenCount(task.tokensConsumed)}
                                        </td>
                                    </tr>
                                );
                            })}
                        </tbody>
                    </table>
                    {snapshots.length > 0 ? (
                        <div className="dc-mt-6 dc-flex-col dc-gap-4">
                            <div className="dc-dim">── integration snapshots ──</div>
                            {snapshots.map((snap, idx) => (
                                <div key={snap.id} className="dc-text-12">
                                    snap-{String(idx + 1)} ·{' '}
                                    {snap.snapshotSha ? snap.snapshotSha.slice(0, 7) : 'pending'} ·{' '}
                                    {snap.state} (upstream:{' '}
                                    {snap.upstreamTaskIds
                                        .map((id) => taskById.get(id)?.logicalKey ?? id)
                                        .join(', ')}
                                    )
                                </div>
                            ))}
                        </div>
                    ) : null}
                    <div className="dc-dim dc-text-12 dc-mt-6">keys: j/k or ↑/↓ to move</div>
                </div>
            )}
        </section>
    );
}
