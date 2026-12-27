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
  { id: "supervisor", label: "Supervisor", sublabel: "step guard", x: 16, y: 122, w: 108, h: 54 },
  { id: "escalation_fallback", label: "Loop Guard", sublabel: "steps >= 18", x: 16, y: 214, w: 108, h: 54 },
  { id: "triage", label: "Triage", sublabel: "intent + cents", x: 146, y: 122, w: 108, h: 54 },
  { id: "policy_rag", label: "Policy RAG", sublabel: "HNSW + GIN", x: 276, y: 122, w: 112, h: 54 },
  { id: "tool_lookup", label: "Order Lookup", sublabel: "SQL ledger", x: 410, y: 122, w: 114, h: 54 },
  // Parallel Send() fan-out column
  { id: "fraud_velocity_check", label: "Fraud Velocity", sublabel: "Send() 90d", x: 552, y: 36, w: 122, h: 52 },
  { id: "carrier_claim_check", label: "Carrier Risk", sublabel: "Send() status", x: 552, y: 123, w: 122, h: 52 },
  { id: "customer_tenure_check", label: "Tier Alignment", sublabel: "Send() policy", x: 552, y: 210, w: 122, h: 52 },
  // Fan-in + Guard
  { id: "risk_aggregator", label: "Risk Fan-In", sublabel: "merge x3", x: 702, y: 122, w: 112, h: 54 },
  { id: "action_guard", label: "Action Guard", sublabel: "$50 / $1k", x: 836, y: 122, w: 114, h: 54 },
  // Dual-Control HITL Gates
  { id: "hitl_pause", label: "HITL Gate 1", sublabel: "interrupt()", x: 836, y: 214, w: 114, h: 54 },
  { id: "second_hitl_pause", label: "HITL Gate 2", sublabel: "4-eyes quorum", x: 974, y: 214, w: 118, h: 54 },
  // Terminal execution / rejection
  { id: "execute", label: "Execute", sublabel: "receipt check", x: 974, y: 122, w: 118, h: 54 },
  { id: "reject_case", label: "Reject", sublabel: "zero payout", x: 1116, y: 214, w: 102, h: 54 },
  { id: "respond", label: "Respond", sublabel: "summary", x: 1116, y: 122, w: 102, h: 54 },
];

const EDGES: Array<{ from: string; to: string; dashed?: boolean }> = [
  { from: "supervisor", to: "triage" },
  { from: "supervisor", to: "escalation_fallback", dashed: true },
  { from: "triage", to: "policy_rag" },
  { from: "policy_rag", to: "tool_lookup" },
  { from: "tool_lookup", to: "fraud_velocity_check" },
  { from: "tool_lookup", to: "carrier_claim_check" },
  { from: "tool_lookup", to: "customer_tenure_check" },
  { from: "fraud_velocity_check", to: "risk_aggregator" },
  { from: "carrier_claim_check", to: "risk_aggregator" },
  { from: "customer_tenure_check", to: "risk_aggregator" },
  { from: "risk_aggregator", to: "action_guard" },
  { from: "action_guard", to: "execute" },
  { from: "action_guard", to: "hitl_pause" },
  { from: "hitl_pause", to: "execute" },
  { from: "hitl_pause", to: "second_hitl_pause" },
  { from: "hitl_pause", to: "reject_case", dashed: true },
  { from: "second_hitl_pause", to: "execute" },
  { from: "second_hitl_pause", to: "reject_case" },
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
  // Same column vertical edge
  if (Math.abs(from.x - to.x) < 10) {
    const x = from.x + from.w / 2;
    return `M ${x} ${from.y + from.h} L ${x} ${to.y}`;
  }
  // Long fallback edge along bottom
  if (from.id === "escalation_fallback" && to.id === "respond") {
    const sx = from.x + from.w / 2;
    const sy = from.y + from.h;
    const ex = to.x + to.w / 2;
    const ey = to.y + to.h;
    return `M ${sx} ${sy} L ${sx} 298 L ${ex} 298 L ${ex} ${ey}`;
  }
  // Reject curved bypass from Gate 1 to Reject
  if (from.id === "hitl_pause" && to.id === "reject_case") {
    const sx = from.x + from.w / 2;
    const sy = from.y + from.h;
    const ex = to.x + to.w / 2;
    const ey = to.y + to.h;
    return `M ${sx} ${sy} L ${sx} 284 L ${ex} 284 L ${ex} ${ey}`;
  }
  // Gate 1 diagonal up to Execute
  if (from.id === "hitl_pause" && to.id === "execute") {
    return `M ${from.x + from.w} ${from.y + 18} C ${from.x + from.w + 18} ${from.y + 18}, ${to.x - 18} ${to.y + to.h - 14}, ${to.x} ${to.y + to.h - 14}`;
  }
  // Gate 2 up to Execute
  if (from.id === "second_hitl_pause" && to.id === "execute") {
    const x = from.x + from.w / 2;
    return `M ${x} ${from.y} L ${x} ${to.y + to.h}`;
  }
  // Reject up to Respond
  if (from.id === "reject_case" && to.id === "respond") {
    const x = from.x + from.w / 2;
    return `M ${x} ${from.y} L ${x} ${to.y + to.h}`;
  }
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
    <div className="surface-panel min-w-0 rounded-lg p-3 sm:p-4">
      <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
        <div>
          <h2 className="font-display text-base font-semibold text-[#f8fafc]">
            LangGraph Parallel Topology (v2.0)
          </h2>
          <p className="text-xs text-[#94a3b8]">
            Click or press Enter on any node to inspect state. Send() fans out 3 concurrent checks before Dual-Control gates.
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

      <div className="w-full min-w-0 overflow-x-auto rounded-md border border-[#1e293b] bg-[#0b1120] p-2">
        <svg
          viewBox="0 0 1236 314"
          className="h-auto w-full min-w-[920px]"
          role="group"
          aria-label="Interactive LangGraph v2.0 parallel execution DAG"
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

          <pattern id="grid-dots" width="24" height="24" patternUnits="userSpaceOnUse">
            <circle cx="2" cy="2" r="0.8" fill="#1e293b" />
          </pattern>
          <rect x="0" y="0" width="1236" height="314" fill="url(#grid-dots)" />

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
                  x={node.x + 10}
                  y={node.y + 22}
                  fill={style.text}
                  fontSize="11.5"
                  fontWeight="600"
                  fontFamily="var(--font-space-grotesk), var(--font-inter), sans-serif"
                >
                  {node.label}
                </text>
                <text
                  x={node.x + 10}
                  y={node.y + 39}
                  fill={ms ? style.pill : "#94a3b8"}
                  fontSize="10"
                  fontFamily="var(--font-jetbrains-mono), monospace"
                >
                  {visibleSub}
                </text>
                <circle
                  cx={node.x + node.w - 11}
                  cy={node.y + 14}
                  r="3.8"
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
