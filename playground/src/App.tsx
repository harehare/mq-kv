import { useEffect, useRef, useState } from "react";
import type { FormEvent, KeyboardEvent } from "react";
import { CodeField } from "./components/CodeField";
import { CatalogContext } from "./components/Highlighted";
import { Keys } from "./components/Keys";
import { Replies } from "./components/Replies";
import { examples } from "./examples";
import type { Usage } from "./lib/complete";
import { decode, encode } from "./lib/share";
import { useShell } from "./useShell";

export function App() {
  const shell = useShell();
  // A shared script is shown, not run: whoever opens it can read it first.
  const [script, setScript] = useState(() => decode(location.hash) ?? examples[0]!.script);
  const [example, setExample] = useState(0);
  const [line, setLine] = useState("");
  const [usage, setUsage] = useState<Usage | null>(null);
  const [copied, setCopied] = useState("");
  const history = useRef<string[]>([]);
  const at = useRef(0);
  const { ready, runScript } = shell;

  useEffect(() => {
    const onKey = (event: globalThis.KeyboardEvent) => {
      if (event.key !== "Enter" || !(event.metaKey || event.ctrlKey)) return;
      event.preventDefault();
      runScript(script);
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [runScript, script]);

  function pick(index: number) {
    const chosen = examples[index]!.script;
    setExample(index);
    setScript(chosen);
    shell.empty();
    shell.runScript(chosen);
  }

  async function share() {
    location.hash = `s=${encode(script)}`;
    try {
      await navigator.clipboard.writeText(location.href);
      setCopied("Copied");
    } catch {
      setCopied("In the address bar");
    }
    setTimeout(() => setCopied(""), 1500);
  }

  function submit(event: FormEvent) {
    event.preventDefault();
    const command = line.trim();
    if (!command) return;
    history.current.push(command);
    at.current = history.current.length;
    setLine("");
    setUsage(null);
    shell.run([command]);
  }

  function step(event: KeyboardEvent) {
    const by = { ArrowUp: -1, ArrowDown: 1 }[event.key];
    if (!by) return;
    event.preventDefault();
    at.current = Math.min(Math.max(at.current + by, 0), history.current.length);
    setLine(history.current[at.current] ?? "");
  }

  return (
    <CatalogContext value={shell.catalog}>
      <header>
        <img src="./logo.svg" width="32" height="32" alt="" />
        <h1>
          mq-kv <span>playground</span>
        </h1>
        <p>Runs in this page. Nothing is sent anywhere, and reloading empties it.</p>
        <label>
          Example{" "}
          <select id="examples" disabled={!ready} value={example} onChange={(e) => pick(Number(e.target.value))}>
            {examples.map(({ name }, i) => (
              <option key={name} value={i}>
                {name}
              </option>
            ))}
          </select>
        </label>
        <button id="run" type="button" disabled={!ready} onClick={() => shell.runScript(script)}>
          Run <kbd>⌘/Ctrl ↵</kbd>
        </button>
        <button id="share" type="button" onClick={share}>
          {copied || "Copy link"}
        </button>
        <button id="reset" type="button" disabled={!ready} onClick={shell.empty}>
          Empty data
        </button>
      </header>
      <main>
        <section id="script-pane">
          <h2>
            Commands <small>one a line; quotes may span lines. Tab completes</small>
          </h2>
          <CodeField
            multiline
            id="script"
            label="Commands to run"
            value={script}
            keys={shell.keys}
            onChange={setScript}
            onUsage={setUsage}
          />
          <p id="hint">
            {usage && (
              <>
                <code>{usage.usage}</code> {usage.summary}
              </>
            )}
          </p>
        </section>
        <section id="output-pane">
          <h2>Replies</h2>
          <Replies entries={shell.entries} status={shell.status} />
          <form id="prompt" onSubmit={submit}>
            <label htmlFor="line" id="where">{`db${shell.db}>`}</label>
            <CodeField
              id="line"
              label="A command"
              placeholder="type a command"
              disabled={!ready}
              value={line}
              keys={shell.keys}
              onChange={setLine}
              onUsage={setUsage}
              onKeyDown={step}
            />
          </form>
        </section>
        <Keys db={shell.db} keys={shell.keys} onShow={(command) => shell.run([command])} />
      </main>
    </CatalogContext>
  );
}
