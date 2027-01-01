import { useCallback, useEffect, useRef, useState, type FormEvent, type ReactNode } from "react";
import { startPython, type Engine, type Live } from "./python";
import { loadRecording } from "./recording";
import { Legend, Ring } from "./Ring";
import { Timeline } from "./Timeline";
import type { ClientOp, NodeState, Source, State, Verdict } from "./types";

const REPO: string | undefined = import.meta.env.VITE_REPO; // set when the site is built from the public repository

const STORIES = [
  { id: "failover", title: "A leader crashes" },
  { id: "split_brain", title: "The network splits" },
  { id: "stale_read", title: "A bug gets caught" },
  { id: "stale_read_fixed", title: "The bug, fixed" },
];
const FREE = "free";
const WINDOW = 260; // ticks the client timeline covers

export default function App() {
  const source = useRef<Source | null>(null);
  const [view, setView] = useState(STORIES[0].id);
  const [state, setState] = useState<State | null>(null);
  const [frac, setFrac] = useState(0);
  const [running, setRunning] = useState(true);
  const [speed, setSpeed] = useState(25); // simulated ticks per second
  const [error, setError] = useState("");
  const [engine, setEngine] = useState<Engine | "loading" | "blocked">("loading");
  const hold = useRef({ caption: "", until: 0 });

  useEffect(() => {
    startPython().then(setEngine, (e) => {
      console.info("Live mode is off:", e);
      setEngine("blocked");
    });
  }, []);

  const open = useCallback(async (id: string, bug: string | null = null) => {
    setError("");
    try {
      const next = id === FREE ? (engine as Engine).free(bug) : await loadRecording(id);
      hold.current = { caption: "", until: 0 };
      source.current = next;
      setView(id);
      setState(next.state());
      setRunning(true);
    } catch (e) {
      setError(`This run didn't load (${e instanceof Error ? e.message : e}). Reload the page to try again.`);
    }
  }, [engine]);

  useEffect(() => {
    void open(STORIES[0].id);
    // only once: later changes of `open` come from Python getting ready
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(() => {
    if (!running) return;
    const still = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    let raf = 0;
    let last = performance.now();
    let acc = 0;
    const loop = (t: number) => {
      const src = source.current;
      if (src) {
        // a new caption slows time down for as long as it takes to read it
        const reading = t < hold.current.until;
        acc += (Math.min(t - last, 250) / 1000) * speed * (reading ? 0.12 : 1);
        const whole = Math.floor(acc);
        if (whole > 0) {
          acc -= whole;
          const s = src.step(whole);
          if (s.caption && s.caption !== hold.current.caption)
            hold.current = { caption: s.caption, until: t + 1200 + s.caption.length * 32 * (25 / speed) };
          setState(s);
          if (s.finished || s.failed) setRunning(false);
        }
        setFrac(still ? 0 : acc);
      }
      last = t;
      raf = requestAnimationFrame(loop);
    };
    raf = requestAnimationFrame(loop);
    return () => cancelAnimationFrame(raf);
  }, [running, speed, view]);

  const live = view === FREE;
  const act = (method: string, ...args: unknown[]) => {
    if (live && source.current) setState((source.current as Live).call(method, ...args));
  };
  const at = STORIES.findIndex((s) => s.id === view);
  const ended = !!state?.finished;

  return (
    <div className="page">
      <header>
        <h1>Five servers, one truth</h1>
        <p>
          QuorumKV keeps the same data on five machines and keeps its answers correct while they crash and lose contact.
          Watch a crash, a network split and a bug play out.
        </p>
        {REPO && (
          <p className="links">
            <a href={REPO}>Source code</a>
            <a href={`${REPO}/blob/main/docs/DESIGN.md`}>Design notes</a>
          </p>
        )}
      </header>

      <nav aria-label="Runs">
        {STORIES.map((s) => (
          <button key={s.id} aria-pressed={view === s.id} onClick={() => open(s.id)}>{s.title}</button>
        ))}
        <button className="own" aria-pressed={live} disabled={typeof engine === "string"} onClick={() => open(FREE)}>
          {engine === "loading" ? "Break it yourself (Python is loading)" : "Break it yourself"}
        </button>
      </nav>
      {engine === "blocked" && (
        <p className="note">
          These are recorded runs of the real code. Breaking it yourself needs Python in the browser, and this site
          doesn't allow that download.
        </p>
      )}
      {error && <p className="note error" role="alert">{error}</p>}

      {state && (
        <>
          <main>
            <section className="scene" aria-label="The cluster">
              <p className="caption" aria-live="polite">
                {live ? "Click a server to crash it, and again to restart it from its disk." : state.caption}
              </p>
              <Ring state={state} frac={frac} onToggle={live ? (id) => act("toggle_node", id) : undefined} />
              <Legend />
              <div className="transport">
                {ended ? (
                  <>
                    <button onClick={() => open(view)}>Play again</button>
                    {at < STORIES.length - 1 && (
                      <button className="strong" onClick={() => open(STORIES[at + 1].id)}>Next: {STORIES[at + 1].title}</button>
                    )}
                    {at === STORIES.length - 1 && typeof engine !== "string" && (
                      <button className="strong" onClick={() => open(FREE)}>Break it yourself</button>
                    )}
                  </>
                ) : (
                  <button onClick={() => setRunning(!running)}>{running ? "Pause" : "Play"}</button>
                )}
                <label>
                  Speed
                  <input type="range" min={5} max={100} step={5} value={speed} onChange={(e) => setSpeed(Number(e.target.value))} />
                </label>
              </div>
            </section>

            <section className="side">
              <Block title="What the clients saw">
                {state.ops.length > 0 ? (
                  <Timeline ops={state.ops} from={Math.max(0, state.now - WINDOW)} to={Math.max(WINDOW, state.now)} />
                ) : (
                  <p className="quiet">Nobody has asked for anything yet.</p>
                )}
              </Block>

              {live && <Controls state={state} act={act} onBug={(bug) => open(FREE, bug)} />}

              {(live || state.verdict) && (
                <Block title="Was every answer correct?">
                  {live && <button className="strong" onClick={() => act("check")}>Check all {state.stats.ops} answers</button>}
                  {state.verdict && <VerdictView verdict={state.verdict} />}
                  {!state.verdict && <p className="quiet">The checker looks for one order of events that explains every answer.</p>}
                </Block>
              )}
              {state.failed && <p className="result bad" role="alert">The run stopped: {state.failed}.</p>}
            </section>
          </main>

          <Logs nodes={state.nodes} />
        </>
      )}

      <section className="facts">
        <h2>How it's built</h2>
        <p>
          The consensus algorithm is Raft, written from scratch in Python with no dependencies. It has pre-vote, check
          quorum, pipelining, group commit, snapshots, and reads that don't touch the log. Clients can retry a write
          without it happening twice, and every write reaches the disk of a majority before it's confirmed.
        </p>
        <p>
          The tests run hundreds of random clusters through lost messages, network splits and crashes, and check every
          client's answers against one real-time order. They also run two versions broken on purpose, to prove that the
          checker notices.
        </p>
      </section>

      <footer>
        Built by <a href="https://github.com/shubhansh13">Shubhansh</a> with help from Claude. Raft is by Diego Ongaro and
        John Ousterhout (2014).
      </footer>
    </div>
  );
}

function Block({ title, children }: { title: string; children: ReactNode }) {
  return (
    <div className="block">
      <h2>{title}</h2>
      {children}
    </div>
  );
}

function VerdictView({ verdict }: { verdict: Verdict }) {
  if (verdict.ok)
    return <p className="result ok" role="status">Yes. All {verdict.ops} operations fit one real-time order.</p>;
  const proof: ClientOp[] = verdict.proof;
  const ends = proof.map((o) => o.end ?? verdict.at);
  const from = Math.min(...proof.map((o) => o.start));
  const culprit = proof.filter((o) => o.end !== null).sort((a, b) => a.end! - b.end!).at(-1);
  return (
    <div role="status">
      <p className="result bad">No. There is no order of events that gives these answers:</p>
      <Timeline ops={proof} from={from} to={Math.max(...ends)} culprit={culprit} />
    </div>
  );
}

function Controls({ state, act, onBug }: {
  state: State;
  act: (method: string, ...args: unknown[]) => void;
  onBug: (bug: string | null) => void;
}) {
  const [key, setKey] = useState("city");
  const [value, setValue] = useState("Bhopal");
  const busy = state.ops.some((o) => o.client === "you" && o.end === null);
  const write = (e: FormEvent) => {
    e.preventDefault();
    act("submit", "put", key, value);
  };
  return (
    <>
      <Block title="Break things">
        <div className="row">
          <button onClick={() => act("isolate_leader")} disabled={!state.leader}>Cut off the leader</button>
          <button onClick={() => act("split")}>Split the network</button>
          <button onClick={() => act("heal")}>Heal the network</button>
        </div>
        <label className="slider">
          Lose {Math.round(state.drop * 100)}% of messages
          <input type="range" min={0} max={0.6} step={0.05} value={state.drop}
            onChange={(e) => act("set_drop", Number(e.target.value))} />
        </label>
        <label className="tick">
          <input type="checkbox" checked={state.auto_chaos} onChange={(e) => act("set_chaos", e.target.checked)} />
          Random crashes and splits
        </label>
        <label className="tick">
          <input type="checkbox" checked={state.bug !== null} onChange={(e) => onBug(e.target.checked ? "stale_reads" : null)} />
          Add the stale read bug, then cut off the leader
        </label>
      </Block>
      <Block title="Write something yourself">
        <form className="row" onSubmit={write}>
          <input value={key} onChange={(e) => setKey(e.target.value)} aria-label="Key" required maxLength={12} />
          <input value={value} onChange={(e) => setValue(e.target.value)} aria-label="Value" required maxLength={16} />
          <button type="submit" disabled={busy}>Write</button>
          <button type="button" disabled={busy || !key} onClick={() => act("submit", "get", key)}>Read</button>
        </form>
        {busy && <p className="quiet">Waiting for a majority to answer.</p>}
      </Block>
    </>
  );
}

function entryText(cmd: string) {
  if (cmd === "no-op") return "new leader";
  return cmd.replace(/^put (.*?)=/, "$1 = ").replace(/^cas (\S+) (.*)→(.*)$/, "$1: $2 to $3").replace("None", "nothing");
}

const SHOWN = 10;

function Logs({ nodes }: { nodes: NodeState[] }) {
  const last = Math.max(0, ...nodes.map((n) => n.last_index));
  const first = Math.max(1, last - SHOWN + 1);
  const columns = Array.from({ length: SHOWN }, (_, i) => first + i);
  return (
    <section className="logs">
      <h2>The five logs, side by side</h2>
      <p>
        Filled entries are on a majority and permanent. Outlined ones can still be replaced. Each colour is one leader's
        term.
      </p>
      <div className="scroll">
        <table>
          <tbody>
            {nodes.map((n) => {
              const byIndex = new Map(n.log.map((e) => [e.index, e]));
              return (
                <tr key={n.id} className={n.alive ? "" : "off"}>
                  <th scope="row">{n.id}</th>
                  {columns.map((c) => {
                    const e = byIndex.get(c);
                    if (!e) return <td key={c} className={c <= n.snapshot_index ? "snap" : ""}>{c <= n.snapshot_index ? "snapshot" : ""}</td>;
                    return (
                      <td key={c} className={`term${e.term % 5} ${e.committed ? "done" : "open"}`}>
                        {entryText(e.cmd)}
                      </td>
                    );
                  })}
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </section>
  );
}
