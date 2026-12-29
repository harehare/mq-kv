import { quote, type Key } from "../lib/complete";

// What shows the value of each type.
const show: Record<string, (key: string) => string> = {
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

interface Props {
  db: number;
  keys: readonly Key[];
  onShow(command: string): void;
}

export function Keys({ db, keys, onShow }: Props) {
  return (
    <aside>
      <h2>
        Keys <small>{`db${db} · ${keys.length}`}</small>
      </h2>
      <ul id="keys">
        {keys.map(({ type, name }) => (
          <li key={name}>
            <button type="button" title={name} onClick={() => show[type] && onShow(show[type](quote(name)))}>
              <small>{type}</small>
              <span>{name}</span>
            </button>
          </li>
        ))}
      </ul>
    </aside>
  );
}
