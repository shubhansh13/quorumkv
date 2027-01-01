// Starts Pyodide (CPython compiled to WebAssembly) with the quorumkv package,
// so the page can run the real simulation instead of a recording of it.
import type { Source, State } from "./types";

// VITE_PYODIDE points elsewhere for an offline build
const PYODIDE = new URL(
  import.meta.env.VITE_PYODIDE ?? "https://cdn.jsdelivr.net/pyodide/v0.29.5/full/",
  document.baseURI,
).href;

type Py = {
  runPython(code: string): unknown;
  FS: { mkdirTree(p: string): void; writeFile(p: string, data: string): void };
};
type PyPlayground = Record<string, (...args: unknown[]) => unknown> & { destroy(): void };

export class Live implements Source {
  constructor(private pg: PyPlayground) {}
  step(n: number): State {
    return JSON.parse(this.pg.step(n) as string);
  }
  state(): State {
    return JSON.parse(this.pg.state() as string);
  }
  call(method: string, ...args: unknown[]): State {
    this.pg[method](...args);
    return this.state();
  }
}

export type Engine = {
  free(bug: string | null): Live;
};

export async function startPython(): Promise<Engine> {
  // Ask for a small file first. Where the host doesn't let pages fetch from the
  // CDN this fails at once; loadPyodide would hang instead of reporting it.
  const probe = await fetch(`${PYODIDE}pyodide-lock.json`);
  if (!probe.ok) throw new Error(`Pyodide: ${probe.status}`);

  await new Promise<void>((resolve, reject) => {
    const tag = document.createElement("script");
    tag.src = `${PYODIDE}pyodide.js`;
    tag.onload = () => resolve();
    tag.onerror = () => reject(new Error("the Pyodide script didn't load"));
    document.head.appendChild(tag);
  });
  const load = (window as unknown as { loadPyodide(o: object): Promise<Py> }).loadPyodide;
  const py = await load({ indexURL: PYODIDE });

  const base = `${import.meta.env.BASE_URL}py/`;
  const files: string[] = await (await fetch(`${base}files.json`)).json();
  py.FS.mkdirTree("/home/pyodide/quorumkv");
  await Promise.all(
    files.map(async (f) => {
      py.FS.writeFile(`/home/pyodide/quorumkv/${f}`, await (await fetch(`${base}quorumkv/${f}`)).text());
    }),
  );
  py.runPython(`
import sys
sys.path.insert(0, "/home/pyodide")
from quorumkv.playground import Playground
`);
  return {
    free: (bug) => {
      const seed = Math.floor(Math.random() * 1e6);
      return new Live(py.runPython(`Playground(seed=${seed}, bug=${bug ? JSON.stringify(bug) : "None"})`) as PyPlayground);
    },
  };
}
