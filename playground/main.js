import init, { Playground, catalog, commands } from "./pkg/mq_kv_wasm.js";
import { complete, quote } from "./complete.js";
import { examples } from "./examples.js";
import { highlight, load, paint } from "./highlight.js";

const MAX_KEYS = 500;
const MAX_ENTRIES = 500;
const $ = (id) => document.getElementById(id);

// What shows each type, for the list of keys.
const show = {
  string: (k) => `GET ${k}`,
  hash: (k) => `HGETALL ${k}`,
  list: (k) => `LRANGE ${k} 0 -1`,
  set: (k) => `SMEMBERS ${k}`,
  zset: (k) => `ZRANGE ${k} 0 -1 WITHSCORES`,
  stream: (k) => `XRANGE ${k} - +`,
  markdown: (k) => `MD.GET ${k}`,
  memory: (k) => `MEM.SEARCH ${k} ""`,
  pathhash: (k) => `PHPATHSCAN ${k} 0`,
};

let playground;
const history = [];
let at = 0;

function run(command) {
  const entry = document.createElement("div");
  entry.className = "entry";
  const typed = document.createElement("pre");
  typed.className = "command";
  const where = document.createElement("span");
  where.className = "where";
  where.textContent = `db${playground.database()}> `;
  const code = document.createElement("span");
  paint(code, command);
  typed.append(where, code);
  const reply = document.createElement("pre");
  reply.className = "reply";
  try {
    reply.textContent = playground.run(command);
  } catch (error) {
    // A panic leaves the module unusable, so it is started over.
    reply.textContent = `(error) the playground crashed and was emptied: ${error.message}`;
    start();
  }
  if (reply.textContent.startsWith("(error)")) entry.classList.add("failed");
  entry.append(typed, reply);
  const output = $("output");
  output.append(entry);
  while (output.childElementCount > MAX_ENTRIES) output.firstChild.remove();
  output.scrollTop = output.scrollHeight;
}

function keys() {
  const flat = playground?.keys(MAX_KEYS) ?? [];
  return Array.from({ length: flat.length / 2 }, (_, i) => ({ type: flat[2 * i], name: flat[2 * i + 1] }));
}

function refresh() {
  const items = [];
  for (const { type: kind, name } of keys()) {
    const button = document.createElement("button");
    button.type = "button";
    button.title = name;
    const label = document.createElement("small");
    label.textContent = kind;
    const text = document.createElement("span");
    text.textContent = name;
    button.append(label, text);
    button.addEventListener("click", () => {
      run(show[kind](quote(name)));
      refresh();
    });
    const item = document.createElement("li");
    item.append(button);
    items.push(item);
  }
  $("keys").replaceChildren(...items);
  $("count").textContent = `db${playground.database()} · ${items.length}`;
  $("where").textContent = `db${playground.database()}>`;
}

function start() {
  try {
    playground?.free();
  } catch {
    // One that crashed cannot be freed.
  }
  playground = new Playground();
}

function empty() {
  start();
  $("output").replaceChildren();
  refresh();
}

function runScript() {
  for (const command of commands($("script").value)) run(command);
  refresh();
}

// The script travels in the part of the address that is not sent to a server.
const encode = (text) =>
  btoa(String.fromCharCode(...new TextEncoder().encode(text)))
    .replaceAll("+", "-")
    .replaceAll("/", "_")
    .replaceAll("=", "");
const decode = (text) =>
  new TextDecoder().decode(
    Uint8Array.from(atob(text.replaceAll("-", "+").replaceAll("_", "/")), (c) => c.charCodeAt(0)),
  );

function shared() {
  const match = location.hash.match(/^#s=([\w-]+)$/);
  if (!match) return null;
  try {
    return decode(match[1]);
  } catch {
    return null;
  }
}

$("examples").append(...examples.map((e, i) => new Option(e.name, i)));
// A shared script is shown, not run: whoever opens it can read it first.
$("script").value = shared() ?? examples[0].script;

const repaint = highlight($("script"));
const repaintLine = highlight($("line"));
complete($("script"), { keys, hint: $("hint") });
complete($("line"), { keys, hint: $("hint") });

$("examples").addEventListener("change", (event) => {
  $("script").value = examples[event.target.value].script;
  repaint();
  empty();
  runScript();
});
$("run").addEventListener("click", runScript);
$("reset").addEventListener("click", empty);
$("share").addEventListener("click", async () => {
  location.hash = `s=${encode($("script").value)}`;
  const button = $("share");
  try {
    await navigator.clipboard.writeText(location.href);
    button.textContent = "Copied";
  } catch {
    button.textContent = "In the address bar";
  }
  setTimeout(() => (button.textContent = "Copy link"), 1500);
});
document.addEventListener("keydown", (event) => {
  if (event.key === "Enter" && (event.metaKey || event.ctrlKey) && playground) {
    event.preventDefault();
    runScript();
  }
});
$("prompt").addEventListener("submit", (event) => {
  event.preventDefault();
  const command = $("line").value.trim();
  if (!command) return;
  history.push(command);
  at = history.length;
  $("line").value = "";
  repaintLine();
  $("hint").replaceChildren();
  run(command);
  refresh();
});
$("line").addEventListener("keydown", (event) => {
  const step = { ArrowUp: -1, ArrowDown: 1 }[event.key];
  if (!step) return;
  event.preventDefault();
  at = Math.min(Math.max(at + step, 0), history.length);
  $("line").value = history[at] ?? "";
  repaintLine();
});

const controls = [$("run"), $("reset"), $("examples"), $("line")];
for (const control of controls) control.disabled = true;
$("output").textContent = "Loading…";
try {
  await init();
  load(catalog());
  repaint();
  empty();
  for (const control of controls) control.disabled = false;
} catch (error) {
  $("output").textContent = `Could not load the WebAssembly module: ${error.message}`;
}
