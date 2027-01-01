// Copies the Python package into public/py so the browser can load the very
// same files the tests run, and writes the list of files next to them.
import { execFileSync } from "node:child_process";
import { cpSync, mkdirSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const src = join(here, "..", "..", "quorumkv");
const dst = join(here, "..", "public", "py", "quorumkv");
rmSync(dst, { recursive: true, force: true });
mkdirSync(dst, { recursive: true });
// the network server and client aren't needed (or usable) in the browser
const skip = new Set(["server.py", "client.py", "bench.py", "__main__.py"]);
const files = readdirSync(src).filter((f) => f.endsWith(".py") && !skip.has(f));
for (const f of files) cpSync(join(src, f), join(dst, f));
writeFileSync(join(dst, "..", "files.json"), JSON.stringify(files));
console.log(`copied ${files.length} Python files`);

// recorded runs of the guided scenarios, which play before Python is ready
const python = process.env.PYTHON ?? "python3";
execFileSync(python, [join(here, "..", "..", "scripts", "record.py"), join(here, "..", "public", "runs")], {
  stdio: "inherit",
});
