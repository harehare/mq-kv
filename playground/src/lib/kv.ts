// The WebAssembly module, built by `just build-wasm` into `pkg/`.

import init, { Playground, catalog, commands } from "../../pkg/mq_kv_wasm.js";
import type { Key } from "./complete";
import { readCatalog, type Catalog } from "./syntax";

const MAX_KEYS = 500;

export interface Reply {
  db: number;
  text: string;
}

export interface Kv {
  catalog: Catalog;
  run(command: string): Reply;
  keys(): Key[];
  database(): number;
  /** Starts over with empty data. */
  reset(): void;
  split(script: string): string[];
}

export async function loadKv(): Promise<Kv> {
  await init();
  let playground = new Playground();

  const reset = () => {
    try {
      playground.free();
    } catch {
      // One that crashed cannot be freed.
    }
    playground = new Playground();
  };

  return {
    catalog: readCatalog(catalog()),
    reset,
    split: commands,
    database: () => playground.database(),
    keys() {
      const flat = playground.keys(MAX_KEYS);
      return Array.from({ length: flat.length / 2 }, (_, i) => ({
        type: flat[2 * i]!,
        name: flat[2 * i + 1]!,
      }));
    },
    run(command) {
      const db = playground.database();
      try {
        return { db, text: playground.run(command) };
      } catch (error) {
        // A panic leaves the module unusable, so it is started over.
        reset();
        return { db, text: `(error) the playground crashed and was emptied: ${String(error)}` };
      }
    },
  };
}
