// Runs each scenario of a harness in its own worker thread of this one Node process (#13088). A worker has its own globals and its own
// module registry, so a scenario sees nothing of another, as with a process each, without the cost of starting one.
// Usage: node run-scenarios.mjs <harness.mjs> <js directory> <scenario>...
// Prints one JSON object: scenario -> { code, stdout, stderr, timedOut }.
import { Worker } from "node:worker_threads";
import { pathToFileURL } from "node:url";

const LIMIT_MS = 20000;
const AT_ONCE = 4;
const [harness, jsDir, ...scenarios] = process.argv.slice(2);

function run(scenario) {
  return new Promise((resolve) => {
    const worker = new Worker(pathToFileURL(harness), { argv: [jsDir, scenario], stdout: true, stderr: true });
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

const results = {};
const waiting = [...scenarios];
await Promise.all(Array.from({ length: AT_ONCE }, async () => {
  while (waiting.length) {
    const scenario = waiting.shift();
    results[scenario] = await run(scenario);
  }
}));
console.log(JSON.stringify(results));
