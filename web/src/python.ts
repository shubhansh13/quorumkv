// Loads Pyodide (CPython compiled to WebAssembly) and the quorumkv package,
// then hands back a thin wrapper around quorumkv.playground.Playground.

// Pyodide 0.29.5 (CPython 3.13 on WebAssembly) from its official CDN
// (VITE_PYODIDE points elsewhere for an offline build)
const PYODIDE = new URL(
  import.meta.env.VITE_PYODIDE ?? "https://cdn.jsdelivr.net/pyodide/v0.29.5/full/",
  document.baseURI,
).href;

export type Playground = {
  step(n: number): State;
  state(): State;
  call(method: string, ...args: unknown[]): unknown;
  check(): { ok: boolean; key: string | null; ops: number };
  reset(seed: number): void;
};

export type LogEntry = { index: number; term: number; cmd: string; committed: boolean };
export type NodeState = {
  id: string;
  alive: boolean;
  group: number;
  role: string;
  term: number;
  leader?: string | null;
  commit?: number;
  last_index: number;
  snapshot_index: number;
  log: LogEntry[];
  data?: Record<string, unknown>;
};
export type Flight = { from: string; to: string; kind: string; at: number; sent: number; n?: number; prevote?: boolean };
export type Op = { client: string; op: string; key: string; value: unknown; expect: unknown; start: number; end: number | null; result: Record<string, unknown> | null };
export type State = {
  now: number;
  nodes: NodeState[];
  messages: Flight[];
  events: [number, string][];
  stats: { sent: number; dropped: number; delivered: number; elections: number; ops: number };
  leader: string | null;
  ui: Op[];
  load: boolean;
  auto_chaos: boolean;
  drop: number;
  seed: number;
};

type Py = {
  runPython(code: string): unknown;
  FS: { mkdirTree(p: string): void; writeFile(p: string, data: string): void };
  globals: { get(name: string): any };
};

export async function loadPlayground(onProgress: (text: string) => void): Promise<Playground> {
  onProgress("Downloading Python (WebAssembly)…");
  const { loadPyodide } = await import(/* @vite-ignore */ `${PYODIDE}pyodide.mjs`);
  const py: Py = await loadPyodide({ indexURL: PYODIDE });

  onProgress("Loading the quorumkv package…");
  const base = `${import.meta.env.BASE_URL}py/`;
  const files: string[] = await (await fetch(`${base}files.json`)).json();
  py.FS.mkdirTree("/home/pyodide/quorumkv");
  await Promise.all(
    files.map(async (f) => {
      const text = await (await fetch(`${base}quorumkv/${f}`)).text();
      py.FS.writeFile(`/home/pyodide/quorumkv/${f}`, text);
    }),
  );
  py.runPython(`
import sys, json
sys.path.insert(0, "/home/pyodide")
from quorumkv.playground import Playground
pg = Playground(5, 1)
`);
  let pg = py.globals.get("pg");

  return {
    step: (n) => JSON.parse(pg.step(n)),
    state: () => JSON.parse(pg.state()),
    call: (method, ...args) => pg[method](...args),
    check: () => JSON.parse(pg.check()),
    reset: (seed) => {
      py.runPython(`pg = Playground(5, ${Math.floor(seed)})`);
      pg = py.globals.get("pg");
    },
  };
}
