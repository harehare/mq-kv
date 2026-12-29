import { useEffect, useRef, useState } from "react";
import { categories, type Example } from "../examples";
import { Highlighted } from "./Highlighted";

type Props = {
  /** The script shown now, whose card is marked. */
  current: string;
  onPick: (example: Example) => void;
  onClose: () => void;
};

/** The examples by category, each with the commands it runs. */
export function Examples({ current, onPick, onClose }: Props) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [at, setAt] = useState(() =>
    Math.max(
      categories.findIndex((c) => c.examples.some((e) => e.script === current)),
      0,
    ),
  );

  // Shown as a modal, it keeps the focus and closes on Escape by itself.
  useEffect(() => dialog.current!.showModal(), []);

  return (
    <dialog
      ref={dialog}
      id="gallery"
      aria-labelledby="gallery-title"
      onClose={onClose}
      // A click on the backdrop lands on the dialog itself.
      onClick={(e) => e.target === dialog.current && dialog.current.close()}
    >
      <div className="sheet">
        <div className="title">
          <h2 id="gallery-title">Examples</h2>
          <button type="button" aria-label="Close" onClick={() => dialog.current!.close()}>
            ✕
          </button>
        </div>
        <nav aria-label="Categories">
          {categories.map(({ name }, i) => (
            <button key={name} type="button" aria-pressed={i === at} onClick={() => setAt(i)}>
              {name}
            </button>
          ))}
        </nav>
        <ul>
          {categories[at]!.examples.map((example) => (
            <li key={example.name}>
              <button type="button" aria-current={example.script === current} onClick={() => onPick(example)}>
                <strong>{example.name}</strong>
                <small>{example.about}</small>
                <pre>
                  <Highlighted text={example.script.trimEnd()} />
                </pre>
              </button>
            </li>
          ))}
        </ul>
      </div>
    </dialog>
  );
}
