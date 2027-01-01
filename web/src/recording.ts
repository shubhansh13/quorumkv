// Plays a run recorded by scripts/record.py. Frames hold only what changed.
import type { NodeState, Source, State } from "./types";

type Frame = Partial<Omit<State, "nodes">> & { nodes?: (Partial<NodeState> & { gone?: string[] })[] };

export class Recording implements Source {
  private at = -1;
  private now: State = { nodes: [] } as unknown as State;

  constructor(private frames: Frame[]) {
    this.step(1);
  }

  step(n: number): State {
    for (; n > 0 && this.at < this.frames.length - 1; n--) this.apply(this.frames[++this.at]);
    return this.now;
  }

  state(): State {
    return this.now;
  }

  private apply({ nodes, ...rest }: Frame) {
    const merged = nodes
      ? nodes.map(({ gone, ...changed }, i) => {
          const node = { ...this.now.nodes[i], ...changed } as Record<string, unknown>;
          gone?.forEach((k) => delete node[k]);
          return node as unknown as NodeState;
        })
      : this.now.nodes;
    this.now = { ...this.now, ...rest, nodes: merged };
  }
}

export async function loadRecording(name: string): Promise<Recording> {
  const res = await fetch(`${import.meta.env.BASE_URL}runs/${name}.json`);
  if (!res.ok) throw new Error(`run ${name}: ${res.status}`);
  return new Recording((await res.json()).frames);
}
