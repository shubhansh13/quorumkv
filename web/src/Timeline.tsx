import type { ClientOp } from "./types";

const W = 520;
const LANE = 58;
const LEFT = 42;

/** Client operations as bars, from when they were sent to when they were answered. */
export function Timeline({ ops, from, to, culprit }: { ops: ClientOp[]; from: number; to: number; culprit?: ClientOp }) {
  const clients = [...new Set(ops.map((o) => o.client))].sort();
  const x = (t: number) => LEFT + ((Math.max(from, Math.min(to, t)) - from) / (to - from)) * (W - LEFT - 6);
  const height = Math.max(1, clients.length) * LANE;
  return (
    <svg viewBox={`0 0 ${W} ${height}`} className="timeline" role="img"
      aria-label={ops.map((o) => `${o.client}: ${o.text}${o.end === null ? ", waiting" : ""}`).join("; ") || "No operations yet"}>
      {clients.map((c, lane) => {
        const mid = lane * LANE + LANE / 2;
        return (
          <g key={c}>
            <line x1={LEFT} x2={W} y1={mid} y2={mid} className="lane" />
            <text x={0} y={mid + 5} className="who">{c}</text>
            {ops.filter((o) => o.client === c).map((o, i) => {
              const a = x(o.start);
              const b = Math.max(a + 5, x(o.end ?? to));
              const cls = o === culprit ? "wrong" : o.end === null ? "waiting" : o.text.startsWith("read") ? "read" : "wrote";
              const nearEnd = a > W - 110;
              return (
                <g key={o.start} className={`op ${cls}`}>
                  <rect x={a} y={mid - 6} width={b - a} height={12} rx={2} />
                  <text x={nearEnd ? W - 2 : a} y={i % 2 ? mid + 21 : mid - 11} textAnchor={nearEnd ? "end" : "start"}>{o.text}</text>
                </g>
              );
            })}
          </g>
        );
      })}
    </svg>
  );
}
