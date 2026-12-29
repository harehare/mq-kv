// The module and what has been run on it.

import { useCallback, useEffect, useRef, useState } from "react";
import type { Exchange } from "./components/Replies";
import type { Key } from "./lib/complete";
import { loadKv, type Kv } from "./lib/kv";
import type { Catalog } from "./lib/syntax";

const MAX_ENTRIES = 500;
const NOTHING: Catalog = new Map();

export function useShell() {
  const kv = useRef<Kv>(null);
  const nextId = useRef(0);
  const [status, setStatus] = useState("Loading…");
  const [catalog, setCatalog] = useState(NOTHING);
  const [entries, setEntries] = useState<Exchange[]>([]);
  const [keys, setKeys] = useState<Key[]>([]);
  const [db, setDb] = useState(0);

  const refresh = useCallback(() => {
    setKeys(kv.current!.keys());
    setDb(kv.current!.database());
  }, []);

  const run = useCallback(
    (commands: readonly string[]) => {
      const run = commands.map((command) => ({
        id: nextId.current++,
        command,
        ...kv.current!.run(command),
      }));
      setEntries((before) => [...before, ...run].slice(-MAX_ENTRIES));
      refresh();
    },
    [refresh],
  );

  const runScript = useCallback((script: string) => kv.current && run(kv.current.split(script)), [run]);

  const empty = useCallback(() => {
    kv.current!.reset();
    setEntries([]);
    refresh();
  }, [refresh]);

  useEffect(() => {
    let gone = false;
    loadKv().then(
      (loaded) => {
        if (gone) return;
        kv.current = loaded;
        setCatalog(loaded.catalog);
        setStatus("");
        refresh();
      },
      (error) => setStatus(`Could not load the WebAssembly module: ${String(error)}`),
    );
    return () => {
      gone = true;
    };
  }, [refresh]);

  const ready = catalog !== NOTHING;
  return { ready, status, catalog, entries, keys, db, run, runScript, empty };
}
