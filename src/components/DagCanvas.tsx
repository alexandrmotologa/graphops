"use client";

export type NodeRuntimeStatus =
  | "idle"
  | "active"
  | "completed"
  | "interrupted"
  | "rejected";

interface DagCanvasProps {
  nodeStatuses: Record<string, NodeRuntimeStatus>;
  nodeDurations: Record<string, number>;
  selectedNode: string | null;
  onSelectNode: (nodeId: string) => void;
}

interface NodePos {
  id: string;
  label: string;
  sublabel: string;
  x: number;
  y: number;
  w: number;
  h: number;
}

const NODE_LAYOUT: NodePos[] = [
  { id: "supervisor", label: "Supervisor", sublabel: "step guard", x: 24, y: 120, w: 120, h: 56 },
  { id: "triage", label: "Triage", sublabel: "intent + cents", x: 174, y: 120, w: 120, h: 56 },
  { id: "policy_rag", label: "Policy RAG", sublabel: "HNSW + GIN", x: 324, y: 120, w: 124, h: 56 },
  { id: "tool_lookup", label: "Order Lookup", sublabel: "SQL ledger", x: 478, y: 120, w: 124, h: 56 },
  { id: "action_guard", label: "Action Guard", sublabel: "$50 limit", x: 632, y: 120, w: 124, h: 56 },
  { id: "hitl_pause", label: "HITL Gate", sublabel: "interrupt()", x: 632, y: 214, w: 124, h: 56 },
  { id: "execute", label: "Execute", sublabel: "idempotent", x: 794, y: 120, w: 116, h: 56 },
  { id: "reject_case", label: "Reject", sublabel: "zero payout", x: 794, y: 214, w: 116, h: 56 },
  { id: "escalation_fallback", label: "Loop Guard", sublabel: "steps >= 12", x: 24, y: 214, w: 120, h: 56 },
  { id: "respond", label: "Respond", sublabel: "summary", x: 940, y: 120, w: 112, h: 56 },
];

const EDGES: Array<{ from: string; to: string; label?: string; dashed?: boolean }> = [
  { from: "supervisor", to: "triage" },
  { from: "supervisor", to: "escalation_fallback", label: ">=12", dashed: true },
  { from: "triage", to: "policy_rag" },
  { from: "policy_rag", to: "tool_lookup" },
  { from: "tool_lookup", to: "action_guard" },
  { from: "action_guard", to: "execute", label: "auto" },
  { from: "action_guard", to: "hitl_pause", label: "pause" },
  { from: "hitl_pause", to: "execute", label: "ok" },
  { from: "hitl_pause", to: "reject_case", label: "deny" },
  { from: "execute", to: "respond" },
  { from: "reject_case", to: "respond" },
  { from: "escalation_fallback", to: "respond", dashed: true },
];

const STATUS_STYLE: Record<
  NodeRuntimeStatus,
  { fill: string; stroke: string; text: string; pill: string; badge: string }
> = {
  idle: {
    fill: "#111827",
    stroke: "#273549",
    text: "#cbd5e1",
    pill: "#94a3b8",
    badge: "Idle",
  },
  active: {
    fill: "#0c2231",
    stroke: "#06b6d4",
    text: "#f8fafc",
    pill: "#67e8f9",
    badge: "Running",
  },
  completed: {
    fill: "#0d2420",
    stroke: "#10b981",
    text: "#f8fafc",
    pill: "#6ee7b7",
    badge: "Done",
  },
  interrupted: {
    fill: "#271d0b",
    stroke: "#f59e0b",
    text: "#f8fafc",
    pill: "#fcd34d",
    badge: "Paused",
  },
  rejected: {
    fill: "#2b121b",
    stroke: "#f43f5e",
    text: "#f8fafc",
    pill: "#fda4af",
    badge: "Denied",
  },
};

function getPos(id: string): NodePos {
  return NODE_LAYOUT.find((n) => n.id === id) ?? NODE_LAYOUT[0];
}

function edgePath(from: NodePos, to: NodePos): string {
  // Vertical edges inside same column
  if (Math.abs(from.x - to.x) < 10) {
    const x = from.x + from.w / 2;
    return `M ${x} ${from.y + from.h} L ${x} ${to.y}`;
  }
  // Long fallback edge from escalation_fallback to respond
  if (from.id === "escalation_fallback" && to.id === "respond") {
    const sx = from.x + from.w / 2;
    const sy = from.y + from.h;
    const ex = to.x + to.w / 2;
    const ey = to.y + to.h;
    return `M ${sx} ${sy} L ${sx} 298 L ${ex} 298 L ${ex} ${ey}`;
  }
  // Diagonal from hitl_pause to execute
  if (from.id === "hitl_pause" && to.id === "execute") {
    return `M ${from.x + from.w} ${from.y + 18} C ${from.x + from.w + 22} ${from.y + 18}, ${to.x - 22} ${to.y + to.h - 16}, ${to.x} ${to.y + to.h - 16}`;
  }
  // From reject_case to respond
  if (from.id === "reject_case" && to.id === "respond") {
    return `M ${from.x + from.w} ${from.y + from.h / 2} C ${from.x + from.w + 26} ${from.y + from.h / 2}, ${to.x + 20} ${to.y + to.h + 24}, ${to.x + to.w / 2} ${to.y + to.h}`;
  }
  // Standard horizontal edge
  const sx = from.x + from.w;
  const sy = from.y + from.h / 2;
  const ex = to.x;
  const ey = to.y + to.h / 2;
  const mx = (sx + ex) / 2;
  return `M ${sx} ${sy} C ${mx} ${sy}, ${mx} ${ey}, ${ex} ${ey}`;
}

export function DagCanvas({
  nodeStatuses,
  nodeDurations,
  selectedNode,
  onSelectNode,
}: DagCanvasProps) {
  return (
    <div className="surface-panel rounded-lg p-3 sm:p-4">
      <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
        <div>
          <h2 className="font-display text-base font-semibold text-[#f8fafc]">
            LangGraph Supervisor Topology
          </h2>
          <p className="text-xs text-[#94a3b8]">
            Click or press Enter on any node to inspect its latest state output.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2 text-[11px] font-medium text-[#cbd5e1]">
          <span className="nowrap-control inline-flex items-center gap-1.5 rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5">
            <span className="h-2 w-2 rounded-full bg-[#06b6d4]" />
            Active
          </span>
          <span className="nowrap-control inline-flex items-center gap-1.5 rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5">
            <span className="h-2 w-2 rounded-full bg-[#10b981]" />
            Completed
          </span>
          <span className="nowrap-control inline-flex items-center gap-1.5 rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5">
            <span className="h-2 w-2 rounded-full bg-[#f59e0b]" />
            Interrupt
          </span>
          <span className="nowrap-control inline-flex items-center gap-1.5 rounded border border-[#273549] bg-[#0b1120] px-2 py-0.5">
            <span className="h-2 w-2 rounded-full bg-[#f43f5e]" />
            Rejected
          </span>
        </div>
      </div>

      <div className="w-full overflow-x-auto rounded-md border border-[#1e293b] bg-[#0b1120] p-2">
        <svg
          viewBox="0 0 1076 314"
          className="min-w-[780px] w-full h-auto"
          role="group"
          aria-label="Interactive LangGraph execution DAG"
        >
          <defs>
            <marker
              id="arrow-idle"
              viewBox="0 0 10 10"
              refX="8"
              refY="5"
              markerWidth="6"
              markerHeight="6"
              orient="auto-start-reverse"
            >
              <path d="M 0 1 L 10 5 L 0 9 z" fill="#475569" />
            </marker>
            <marker
              id="arrow-active"
              viewBox="0 0 10 10"
              refX="8"
              refY="5"
              markerWidth="6"
              markerHeight="6"
              orient="auto-start-reverse"
            >
              <path d="M 0 1 L 10 5 L 0 9 z" fill="#10b981" />
            </marker>
            <marker
              id="arrow-amber"
              viewBox="0 0 10 10"
              refX="8"
              refY="5"
              markerWidth="6"
              markerHeight="6"
              orient="auto-start-reverse"
            >
              <path d="M 0 1 L 10 5 L 0 9 z" fill="#f59e0b" />
            </marker>
          </defs>

          {/* Subtle dot grid */}
          <pattern id="grid-dots" width="24" height="24" patternUnits="userSpaceOnUse">
            <circle cx="2" cy="2" r="0.8" fill="#1e293b" />
          </pattern>
          <rect x="0" y="0" width="1076" height="314" fill="url(#grid-dots)" />

          {/* Edges */}
          {EDGES.map((edge) => {
            const from = getPos(edge.from);
            const to = getPos(edge.to);
            const fStatus = nodeStatuses[edge.from] ?? "idle";
            const tStatus = nodeStatuses[edge.to] ?? "idle";
            const isAmber =
              (fStatus === "completed" || fStatus === "interrupted") &&
              tStatus === "interrupted";
            const isGreen =
              (fStatus === "completed" || fStatus === "active") &&
              (tStatus === "completed" || tStatus === "active" || tStatus === "rejected");
            const stroke = isAmber ? "#f59e0b" : isGreen ? "#10b981" : "#334155";
            const marker = isAmber
              ? "url(#arrow-amber)"
              : isGreen
                ? "url(#arrow-active)"
                : "url(#arrow-idle)";
            return (
              <path
                key={`${edge.from}-${edge.to}`}
                d={edgePath(from, to)}
                fill="none"
                stroke={stroke}
                strokeWidth={isGreen || isAmber ? 2 : 1.3}
                strokeDasharray={edge.dashed ? "4 4" : undefined}
                markerEnd={marker}
              />
            );
          })}

          {/* Nodes */}
          {NODE_LAYOUT.map((node) => {
            const status: NodeRuntimeStatus = nodeStatuses[node.id] ?? "idle";
            const style = STATUS_STYLE[status];
            const isSelected = selectedNode === node.id;
            const ms = nodeDurations[node.id];
            const visibleSub = ms ? `${ms} ms` : node.sublabel;
            return (
              <g
                key={node.id}
                role="button"
                tabIndex={0}
                aria-label={`${node.label} ${visibleSub}, status ${style.badge}`}
                onClick={() => onSelectNode(node.id)}
                onKeyDown={(e) => {
                  if (e.key === "Enter" || e.key === " ") {
                    e.preventDefault();
                    onSelectNode(node.id);
                  }
                }}
                className="dag-node cursor-pointer"
              >
                <rect
                  x={node.x}
                  y={node.y}
                  width={node.w}
                  height={node.h}
                  rx="8"
                  fill={style.fill}
                  stroke={isSelected ? "#f8fafc" : style.stroke}
                  strokeWidth={isSelected ? 2 : 1.5}
                />
                <text
                  x={node.x + 12}
                  y={node.y + 23}
                  fill={style.text}
                  fontSize="12.5"
                  fontWeight="600"
                  fontFamily="var(--font-space-grotesk), var(--font-inter), sans-serif"
                >
                  {node.label}
                </text>
                <text
                  x={node.x + 12}
                  y={node.y + 41}
                  fill={ms ? style.pill : "#94a3b8"}
                  fontSize="10.5"
                  fontFamily="var(--font-jetbrains-mono), monospace"
                >
                  {ms ? `${ms} ms` : node.sublabel}
                </text>
                <circle
                  cx={node.x + node.w - 13}
                  cy={node.y + 15}
                  r="4"
                  fill={
                    status === "active"
                      ? "#06b6d4"
                      : status === "completed"
                        ? "#10b981"
                        : status === "interrupted"
                          ? "#f59e0b"
                          : status === "rejected"
                            ? "#f43f5e"
                            : "#334155"
                  }
                />
              </g>
            );
          })}
        </svg>
      </div>
    </div>
  );
}
