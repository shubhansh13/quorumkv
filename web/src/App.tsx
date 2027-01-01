import { useCallback, useEffect, useRef, useState } from "react";
import { loadPlayground, type Flight, type NodeState, type Playground, type State } from "./python";

const REPO = "https://github.com/shubhansh13/quorumkv";

export default function App() {
  const pgRef = useRef<Playground | null>(null);
  const [loading, setLoading] = useState("Starting…");
  const [error, setError] = useState<string | null>(null);
  const [state, setState] = useState<State | null>(null);
  const [running, setRunning] = useState(true);
  const [speed, setSpeed] = useState(25); // simulated ticks per second
  const [frac, setFrac] = useState(0);
  const [verdict, setVerdict] = useState<{ ok: boolean; ops: number; key: string | null; at: number } | null>(null);

  useEffect(() => {
    let cancelled = false;
    loadPlayground(setLoading)
      .then((pg) => {
        if (cancelled) return;
        pgRef.current = pg;
        setState(pg.state());
        setLoading("");
      })
      .catch((e) => setError(e instanceof Error ? e.message : String(e?.message ?? e)));
    return () => {
      cancelled = true;
    };
  }, []);

  // the clock: advance the simulation at `speed` ticks per second
  useEffect(() => {
    if (!running || loading) return;
    let raf = 0;
    let last = performance.now();
    let acc = 0;
    const reduce = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    const loop = (t: number) => {
      acc += ((t - last) / 1000) * speed;
      last = t;
      const whole = Math.min(Math.floor(acc), 200);
      if (whole > 0 && pgRef.current) {
        acc -= whole;
        setState(pgRef.current.step(whole));
      }
      setFrac(reduce ? 0 : acc % 1);
      raf = requestAnimationFrame(loop);
    };
    raf = requestAnimationFrame(loop);
    return () => cancelAnimationFrame(raf);
  }, [running, speed, loading]);

  const act = useCallback((method: string, ...args: unknown[]) => {
    const pg = pgRef.current;
    if (!pg) return;
    pg.call(method, ...args);
    setState(pg.state());
  }, []);

  const verify = () => {
    const pg = pgRef.current;
    if (!pg || !state) return;
    setVerdict({ ...pg.check(), at: state.now });
  };

  const reset = () => {
    const pg = pgRef.current;
    if (!pg) return;
    pg.reset(Math.floor(Math.random() * 1e6));
    setVerdict(null);
    setState(pg.state());
  };

  return (
    <div className="page">
      <header className="intro">
        <h1>Five servers agree on every write. Try to make them disagree.</h1>
        <p>
          QuorumKV is a key-value store replicated with the Raft consensus algorithm. What runs below is the real Python
          implementation, compiled to WebAssembly: crash servers, cut the network, drop packets, and then ask the
          linearizability checker whether any client ever saw a wrong answer.
        </p>
        <p className="links">
          <a href={REPO}>Source on GitHub</a>
          <a href={`${REPO}/blob/main/docs/DESIGN.md`}>How it works</a>
        </p>
      </header>

      {error && <p className="error">Python didn't load: {error}. Reload the page to try again.</p>}
      {!state && !error && <p className="loading">{loading}</p>}

      {state && (
        <>
          <main className="stage">
            <section className="ring-wrap" aria-label="The cluster">
              <Ring state={state} frac={frac} onToggle={(id) => act("toggle_node", id)} />
              <Legend />
            </section>

            <section className="panel" aria-label="Controls">
              <Status state={state} />

              <fieldset>
                <legend>Break things</legend>
                <p className="hint">Click a server to crash it, click again to restart it from its disk.</p>
                <div className="buttons">
                  <button onClick={() => act("isolate_leader")} disabled={!state.leader}>
                    Cut off the leader
                  </button>
                  <button onClick={() => act("split")}>Split the network</button>
                  <button onClick={() => act("heal")}>Heal the network</button>
                </div>
                <label className="range">
                  <span>Packet loss {Math.round(state.drop * 100)}%</span>
                  <input type="range" min={0} max={0.6} step={0.05} value={state.drop}
                    onChange={(e) => act("set_drop", Number(e.target.value))} />
                </label>
                <label className="check">
                  <input type="checkbox" checked={state.auto_chaos} onChange={(e) => act("set_chaos", e.target.checked)} />
                  Random chaos (crashes, partitions)
                </label>
                <label className="check">
                  <input type="checkbox" checked={state.load} onChange={(e) => act("set_load", e.target.checked)} />
                  Background clients writing and reading
                </label>
              </fieldset>

              <ClientForm state={state} onSubmit={(...a) => act("submit", ...a)} />

              <fieldset>
                <legend>Was every answer correct?</legend>
                <p className="hint">
                  Checks every client operation so far against one single, real-time order (Wing &amp; Gong search).
                </p>
                <button className="primary" onClick={verify}>Check linearizability</button>
                {verdict && (
                  <p className={verdict.ok ? "verdict ok" : "verdict bad"} role="status">
                    {verdict.ok
                      ? `Linearizable: all ${verdict.ops} operations fit one order (checked at tick ${verdict.at}).`
                      : `Not linearizable: the history of key “${verdict.key}” has no valid order.`}
                  </p>
                )}
              </fieldset>

              <div className="time">
                <button onClick={() => setRunning(!running)}>{running ? "Pause" : "Play"}</button>
                <button onClick={() => pgRef.current && setState(pgRef.current.step(1))} disabled={running}>
                  Step
                </button>
                <label className="range compact">
                  <span>Speed</span>
                  <input type="range" min={5} max={120} step={5} value={speed} onChange={(e) => setSpeed(Number(e.target.value))} />
                </label>
                <button onClick={reset}>Restart with a new seed</button>
              </div>
            </section>
          </main>

          <Ledger nodes={state.nodes} />
          <Events events={state.events} />
        </>
      )}

      <footer>
        Built by <a href="https://github.com/shubhansh13">Shubhansh</a>. Raft as in Ongaro and Ousterhout (2014), with
        pre-vote, check quorum, ReadIndex reads and snapshots.
      </footer>
    </div>
  );
}

// ---------------------------------------------------------------------------

const SIZE = 460;
const C = SIZE / 2;
const R = 165;

function position(i: number, n: number) {
  const a = -Math.PI / 2 + (2 * Math.PI * i) / n;
  return { x: C + R * Math.cos(a), y: C + R * Math.sin(a) };
}

function Ring({ state, frac, onToggle }: { state: State; frac: number; onToggle: (id: string) => void }) {
  const n = state.nodes.length;
  const pos: Record<string, { x: number; y: number }> = {};
  state.nodes.forEach((node, i) => (pos[node.id] = position(i, n)));
  pos.client = { x: C, y: C };

  const links = [];
  for (let i = 0; i < n; i++)
    for (let j = i + 1; j < n; j++) {
      const a = state.nodes[i], b = state.nodes[j];
      const open = a.group === b.group && a.alive && b.alive;
      links.push(
        <line key={`${a.id}${b.id}`} x1={pos[a.id].x} y1={pos[a.id].y} x2={pos[b.id].x} y2={pos[b.id].y}
          className={open ? "link" : "link cut"} />,
      );
    }

  return (
    <svg viewBox={`0 0 ${SIZE} ${SIZE}`} className="ring" role="img"
      aria-label={`Cluster at tick ${state.now}. Leader: ${state.leader ?? "none"}.`}>
      {links}
      <text x={C} y={C - 6} className="center-label">tick {state.now}</text>
      <text x={C} y={C + 14} className="center-sub">
        {state.leader ? `leader ${state.leader}` : "no leader"}
      </text>
      {state.messages.map((m, k) => (
        <Dot key={k} m={m} now={state.now + frac} from={pos[m.from]} to={pos[m.to]} />
      ))}
      {state.nodes.map((node) => (
        <Server key={node.id} node={node} at={pos[node.id]} onToggle={onToggle} />
      ))}
    </svg>
  );
}

function Dot({ m, now, from, to }: { m: Flight; now: number; from?: { x: number; y: number }; to?: { x: number; y: number } }) {
  if (!from || !to) return null;
  const span = Math.max(1, m.at - m.sent);
  const p = Math.min(1, Math.max(0, (now - m.sent) / span));
  const x = from.x + (to.x - from.x) * p;
  const y = from.y + (to.y - from.y) * p;
  const kind = m.kind === "append" && m.n ? "append data" : m.kind.replace("_", "-");
  const r = m.kind === "append" && m.n ? 5 : m.kind === "request" ? 4 : 3;
  return <circle cx={x} cy={y} r={r} className={`msg ${kind}${m.prevote ? " prevote" : ""}`} />;
}

function Server({ node, at, onToggle }: { node: NodeState; at: { x: number; y: number }; onToggle: (id: string) => void }) {
  const role = node.alive ? node.role : "down";
  const label = `${node.id}, ${role}, term ${node.term}. ${node.alive ? "Crash it" : "Restart it"}`;
  return (
    <g className={`server ${role.replace("-", "")}`} transform={`translate(${at.x} ${at.y})`}
      role="button" tabIndex={0} aria-label={label}
      onClick={() => onToggle(node.id)}
      onKeyDown={(e) => (e.key === "Enter" || e.key === " ") && (e.preventDefault(), onToggle(node.id))}>
      <circle r={34} className="body" />
      {node.group > 0 && <circle r={41} className="island" />}
      <text y={-4} className="name">{node.id}</text>
      <text y={13} className="meta">{node.alive ? `term ${node.term}` : "down"}</text>
      <text y={54} className="role">{role === "precandidate" ? "pre-vote" : role}</text>
    </g>
  );
}

function Legend() {
  const items: [string, string][] = [
    ["append data", "log entries"],
    ["append", "heartbeat"],
    ["vote", "vote request"],
    ["append-resp", "acknowledgement"],
    ["request", "client request"],
  ];
  return (
    <ul className="legend">
      {items.map(([cls, text]) => (
        <li key={cls}>
          <svg width="12" height="12" aria-hidden="true"><circle cx="6" cy="6" r="4" className={`msg ${cls}`} /></svg>
          {text}
        </li>
      ))}
    </ul>
  );
}

function Status({ state }: { state: State }) {
  const leader = state.nodes.find((n) => n.id === state.leader);
  const data = leader?.data ?? {};
  const keys = Object.keys(data);
  return (
    <div className="status">
      <dl>
        <div><dt>Leader</dt><dd>{state.leader ?? "electing…"}</dd></div>
        <div><dt>Committed</dt><dd>{leader?.commit ?? "—"}</dd></div>
        <div><dt>Elections</dt><dd>{state.stats.elections}</dd></div>
        <div><dt>Operations</dt><dd>{state.stats.ops}</dd></div>
        <div><dt>Messages lost</dt><dd>{state.stats.dropped}</dd></div>
      </dl>
      <p className="store">
        {keys.length === 0 ? "The store is empty." : keys.map((k) => (
          <span key={k}><b>{k}</b> = {JSON.stringify(data[k])}</span>
        ))}
      </p>
    </div>
  );
}

function ClientForm({ state, onSubmit }: { state: State; onSubmit: (op: string, key: string, value: string, expect: string) => void }) {
  const [op, setOp] = useState("put");
  const [key, setKey] = useState("city");
  const [value, setValue] = useState("Bhopal");
  const [expect, setExpect] = useState("");
  const last = state.ui[state.ui.length - 1];
  return (
    <fieldset>
      <legend>Be a client</legend>
      <form className="client" onSubmit={(e) => { e.preventDefault(); onSubmit(op, key, value, expect); }}>
        <select value={op} onChange={(e) => setOp(e.target.value)} aria-label="Operation">
          <option value="put">put</option>
          <option value="get">get</option>
          <option value="cas">compare-and-swap</option>
          <option value="delete">delete</option>
        </select>
        <input value={key} onChange={(e) => setKey(e.target.value)} aria-label="Key" placeholder="key" />
        {op === "cas" && <input value={expect} onChange={(e) => setExpect(e.target.value)} aria-label="Expected value" placeholder="if it is" />}
        {(op === "put" || op === "cas") && <input value={value} onChange={(e) => setValue(e.target.value)} aria-label="Value" placeholder="value" />}
        <button type="submit">Send</button>
      </form>
      {last && (
        <p className="answer" role="status">
          {last.op} {last.key} answered after {(last.end ?? 0) - last.start} ticks: {JSON.stringify(last.result)}
        </p>
      )}
    </fieldset>
  );
}

const TERM_HUES = [205, 35, 300, 150, 15, 250, 95, 330];

function Ledger({ nodes }: { nodes: NodeState[] }) {
  const all = nodes.flatMap((n) => n.log.map((e) => e.index));
  if (all.length === 0) return null;
  const hi = Math.max(...all);
  const lo = Math.max(1, hi - 11);
  const cols = Array.from({ length: hi - lo + 1 }, (_, i) => lo + i);
  return (
    <section className="ledger" aria-label="Logs">
      <h2>The logs, lined up by index</h2>
      <p className="hint">
        Colour is the term that wrote the entry. Solid entries are committed and can never change; pale ones can still be
        replaced by a new leader. Matching columns are what Raft guarantees.
      </p>
      <div className="grid" style={{ gridTemplateColumns: `3rem repeat(${cols.length}, minmax(4.5rem, 1fr))` }}>
        <span />
        {cols.map((c) => <span key={c} className="col">{c}</span>)}
        {nodes.map((n) => {
          const byIndex = new Map(n.log.map((e) => [e.index, e]));
          return (
            <div key={n.id} className="row" style={{ display: "contents" }}>
              <span className={`who ${n.alive ? "" : "gone"}`}>{n.id}</span>
              {cols.map((c) => {
                const e = byIndex.get(c);
                if (!e) return <span key={c} className={c <= n.snapshot_index ? "cell snap" : "cell empty"}>{c <= n.snapshot_index ? "snapshot" : ""}</span>;
                const hue = TERM_HUES[e.term % TERM_HUES.length];
                return (
                  <span key={c} className={`cell ${e.committed ? "done" : "open"}`}
                    style={{ ["--h" as string]: hue }} title={`index ${e.index}, term ${e.term}: ${e.cmd}`}>
                    <i>t{e.term}</i> {e.cmd}
                  </span>
                );
              })}
            </div>
          );
        })}
      </div>
    </section>
  );
}

function Events({ events }: { events: [number, string][] }) {
  return (
    <section className="events" aria-label="What happened">
      <h2>What happened</h2>
      <ol reversed>
        {[...events].reverse().slice(0, 12).map(([t, text], i) => (
          <li key={`${t}-${i}`}><time>{t}</time> {text}</li>
        ))}
      </ol>
    </section>
  );
}
