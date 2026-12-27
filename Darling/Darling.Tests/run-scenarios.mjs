// Runs each scenario of a harness in its own worker thread of this one Node process (#13088). A worker has its own globals and its own
// module registry, so a scenario sees nothing of another, as with a process each, without the cost of starting one.
// Usage: node run-scenarios.mjs <harness.mjs> <js directory> <scenario>...
// Prints one JSON object: scenario -> { code, stdout, stderr, timedOut }.
// Or: node run-scenarios.mjs --serve. Each stdin line is a job { id, harness, jsDir, scenario, stdin }, answered by one line with its id.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { Worker } from "node:worker_threads";
import { pathToFileURL } from "node:url";

/* Only for a scenario that hangs: on a busy CI machine one that takes 0.2 s alone has needed more than 20 s (#13702). */
const LIMIT_MS = 60000;
const AT_ONCE = 4;

function run({ harness, jsDir, scenario, stdin = null }, workerData = null) {
  return new Promise((resolve) => {
    const worker = new Worker(pathToFileURL(harness), { argv: [jsDir, scenario], workerData, stdin: stdin !== null, stdout: true, stderr: true });
    if (stdin !== null) worker.stdin.end(stdin);
    const r = { code: null, stdout: "", stderr: "", timedOut: false };
    const text = (name) => {
      worker[name].setEncoding("utf8");
      worker[name].on("data", (d) => (r[name] += d));
      return new Promise((done) => worker[name].on("end", done));
    };
    const ended = [text("stdout"), text("stderr"), new Promise((done) => worker.on("exit", (code) => { r.code = code; done(); }))];
    const timer = setTimeout(() => { r.timedOut = true; worker.terminate(); }, LIMIT_MS);
    worker.on("error", (e) => (r.stderr += String((e && e.stack) || e)));
    Promise.all(ended).then(() => { clearTimeout(timer); resolve(r); });
  });
}

async function runList([harness, jsDir, ...waiting]) {
  const results = {};
  await Promise.all(Array.from({ length: AT_ONCE }, async () => {
    while (waiting.length) {
      const scenario = waiting.shift();
      results[scenario] = await run({ harness, jsDir, scenario });
    }
  }));
  console.log(JSON.stringify(results));
}

/* One copy of the js folder per harness, made at its first job. A harness that writes a stand-in into it writes the same one each time. */
const copies = new Map();
function jsCopy({ harness, jsDir }) {
  if (!copies.has(harness)) {
    const copy = fs.mkdtempSync(path.join(os.tmpdir(), "node-runner-"));
    copies.set(harness, copy);
    fs.cpSync(jsDir, copy, { recursive: true });
    fs.writeFileSync(path.join(copy, "package.json"), '{ "type": "module" }');
  }
  return copies.get(harness);
}

async function serve() {
  for await (const line of createInterface({ input: process.stdin })) {
    const job = JSON.parse(line);
    run(job, { jsCopy: jsCopy(job) }).then((r) => process.stdout.write(JSON.stringify({ id: job.id, ...r }) + "\n"));
  }
  for (const copy of copies.values()) fs.rmSync(copy, { recursive: true, force: true });
  process.exit(0);
}

const args = process.argv.slice(2);
await (args[0] === "--serve" ? serve() : runList(args));
