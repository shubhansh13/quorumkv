import type { Flight, NodeState, State } from "./types";

const W = 460;
const H = 430;
const CX = W / 2;
const CY = 222;
const R = 160;
type Point = { x: number; y: number };

export function Ring({ state, frac, onToggle }: { state: State; frac: number; onToggle?: (id: string) => void }) {
  const pos: Record<string, Point> = { client: { x: CX, y: CY } };
  state.nodes.forEach((node, i) => {
    const a = -Math.PI / 2 + (2 * Math.PI * i) / state.nodes.length;
    pos[node.id] = { x: CX + R * Math.cos(a), y: CY + R * Math.sin(a) };
  });
  const pairs = state.nodes.flatMap((a, i) => state.nodes.slice(i + 1).map((b) => [a, b] as const));

  return (
    <svg viewBox={`0 0 ${W} ${H}`} className="ring" role="group"
      aria-label={`Five servers. Leader: ${state.leader ?? "none"}.`}>
      {pairs.map(([a, b]) => (
        <line key={a.id + b.id} x1={pos[a.id].x} y1={pos[a.id].y} x2={pos[b.id].x} y2={pos[b.id].y}
          className={a.group !== b.group ? "link cut" : a.alive && b.alive ? "link" : "link idle"} />
      ))}
      <circle cx={CX} cy={CY} r={27} className="clients" />
      <text x={CX} y={CY + 4} className="clients-label">clients</text>
      {state.messages.map((m, k) => (
        <Dot key={k} m={m} now={state.now + frac} from={pos[m.from]} to={pos[m.to]} />
      ))}
      {state.nodes.map((node) => <Server key={node.id} node={node} at={pos[node.id]} onToggle={onToggle} />)}
    </svg>
  );
}

function Dot({ m, now, from, to }: { m: Flight; now: number; from?: Point; to?: Point }) {
  if (!from || !to) return null;
  const p = Math.min(1, Math.max(0, (now - m.sent) / Math.max(1, m.at - m.sent)));
  const kind = m.kind === "append" && m.n ? "write" : m.kind.startsWith("vote") ? "vote" : m.kind === "request" ? "request" : "beat";
  return (
    <circle cx={from.x + (to.x - from.x) * p} cy={from.y + (to.y - from.y) * p}
      r={kind === "write" || kind === "vote" ? 5.5 : kind === "request" ? 4.5 : 2.6} className={`msg ${kind}`} />
  );
}

const ROLE: Record<string, string> = { "pre-candidate": "no leader", candidate: "asking for votes", down: "crashed" };

function Server({ node, at, onToggle }: { node: NodeState; at: Point; onToggle?: (id: string) => void }) {
  const role = node.alive ? node.role : "down";
  const inner = (
    <>
      <circle r={36} className="body" />
      {node.group > 0 && <circle r={43} className="island" />}
      <text y={-2} className="name">{node.id}</text>
      <text y={15} className="meta">{node.alive ? `term ${node.term}` : "off"}</text>
      <text y={node.group > 0 ? 60 : 53} className="role">{ROLE[role] ?? role}</text>
    </>
  );
  const cls = `server ${role}`;
  const transform = `translate(${at.x} ${at.y})`;
  if (!onToggle) return <g className={cls} transform={transform}>{inner}</g>;
  return (
    <g className={`${cls} live`} transform={transform} role="button" tabIndex={0}
      aria-label={`${node.id}, ${ROLE[role] ?? role}. ${node.alive ? "Crash it" : "Restart it"}`}
      onClick={() => onToggle(node.id)}
      onKeyDown={(e) => {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          onToggle(node.id);
        }
      }}>
      {inner}
    </g>
  );
}

export function Legend() {
  return (
    <ul className="legend">
      {[["write", "a write being copied"], ["vote", "a vote"], ["request", "a client asking"], ["beat", "heartbeat or reply"]].map(([cls, text]) => (
        <li key={cls}>
          <svg width="12" height="12" aria-hidden="true"><circle cx="6" cy="6" r={cls === "beat" ? 3 : 5} className={`msg ${cls}`} /></svg>
          {text}
        </li>
      ))}
    </ul>
  );
}
