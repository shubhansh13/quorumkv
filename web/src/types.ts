export type LogEntry = { index: number; term: number; cmd: string; committed: boolean };
export type NodeState = {
  id: string;
  alive: boolean;
  group: number;
  role: string;
  term: number;
  leader?: string | null;
  commit?: number;
  last_index: number;
  snapshot_index: number;
  log: LogEntry[];
  data?: Record<string, unknown>;
};
export type Flight = { from: string; to: string; kind: string; at: number; sent: number; n?: number; prevote?: boolean };
export type ClientOp = { client: string; start: number; end: number | null; text: string };
export type Verdict = { ok: boolean; key: string | null; ops: number; at: number; proof: ClientOp[] };
export type State = {
  now: number;
  nodes: NodeState[];
  messages: Flight[];
  events: [number, string][];
  stats: { sent: number; dropped: number; delivered: number; elections: number; ops: number };
  leader: string | null;
  ops: ClientOp[];
  load: boolean;
  auto_chaos: boolean;
  drop: number;
  seed: number;
  bug: string | null;
  caption: string;
  scenario: string | null;
  finished: boolean;
  verdict: Verdict | null;
  failed: string | null;
};

/** Where the picture comes from: a recorded run, or Python running right here. */
export interface Source {
  step(n: number): State;
  state(): State;
}
