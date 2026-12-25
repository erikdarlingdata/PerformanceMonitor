/* Runs the shipped wwwroot/js/plain-text.js on the texts in HARNESS_INPUT (a JSON array of strings) and prints
   {"out": [...]} as one line. WebPlainTextTests starts it as
       node web-plain-text-harness.mjs <folder>
   The folder holds plain-text.js and the tool names module the service serves beside it (mcp-tool-names.js), the module's
   one import. */
import path from "node:path";
import { pathToFileURL } from "node:url";

const jsDir = process.argv[process.argv.length - 1];
const mod = await import(pathToFileURL(path.join(jsDir, "plain-text.js")).href);
const inputs = JSON.parse(process.env.HARNESS_INPUT);
console.log(JSON.stringify({ out: inputs.map((t) => mod.plainText(t)), named: inputs.map((t) => mod.plainTextNamed(t)), counts: inputs.map((t) => mod.plainTextCounts(t)), short: inputs.map((t) => mod.longEmptyLine({ status: "not_collected", message: t }) || mod.plainText(t)), line: mod.NOT_COLLECTED_LINE, tools: mod.MCP_TOOL_NAMES, labels: mod.MEASUREMENT_LABELS, actions: mod.MCP_ACTION_TOOL_NAMES }));
