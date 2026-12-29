import { memo, useLayoutEffect, useRef } from "react";
import type { Reply } from "../lib/kv";
import { Highlighted } from "./Highlighted";

export interface Exchange extends Reply {
  id: number;
  command: string;
}

const Entry = memo(function Entry({ db, command, text }: Exchange) {
  return (
    <div className={text.startsWith("(error)") ? "entry failed" : "entry"}>
      <pre>
        <span className="where">{`db${db}> `}</span>
        <Highlighted text={command} />
      </pre>
      <pre className="reply">{text}</pre>
    </div>
  );
});

export function Replies({ entries, status }: { entries: readonly Exchange[]; status: string }) {
  const output = useRef<HTMLDivElement>(null);

  useLayoutEffect(() => {
    output.current!.scrollTop = output.current!.scrollHeight;
  }, [entries]);

  return (
    <div id="output" ref={output} aria-live="polite">
      {status}
      {entries.map((entry) => (
        <Entry key={entry.id} {...entry} />
      ))}
    </div>
  );
}
