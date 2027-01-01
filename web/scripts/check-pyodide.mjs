// Runs the playground inside Pyodide (WebAssembly CPython) under Node, the
// same runtime the browser uses, to check the Python works there.
import { loadPyodide } from "pyodide";
import { readFileSync } from "node:fs";
import { join } from "node:path";

const py = await loadPyodide();
const dir = join(import.meta.dirname, "..", "public", "py");
const files = JSON.parse(readFileSync(join(dir, "files.json"), "utf8"));
py.FS.mkdirTree("/home/pyodide/quorumkv");
for (const f of files) py.FS.writeFile(`/home/pyodide/quorumkv/${f}`, readFileSync(join(dir, "quorumkv", f), "utf8"));
const t0 = performance.now();
const out = py.runPython(`
import json, sys
sys.path.insert(0, "/home/pyodide")
from quorumkv.playground import Playground
p = Playground(5, 1)
for _ in range(1500):
    s = p.step(1)
st = json.loads(s)
p.split()
for _ in range(500):
    p.step(1)
p.heal()
for _ in range(500):
    p.step(1)
json.dumps({"leader": st["leader"], "ops": st["stats"]["ops"], "check": json.loads(p.check())})
`);
console.log(out, `${((performance.now() - t0) / 2500).toFixed(2)} ms/step`);
