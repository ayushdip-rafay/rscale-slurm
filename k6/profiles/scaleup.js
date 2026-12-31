// S2 part B: one cluster created at FROM nodes, then scaled up by STEP nodes at a time until TO.
// Each scale is sent only after the previous one reached RUNNING or failed; the chain stops at the first failure.
// The instance is left running: the orchestrator reads its operations, then deletes it.
// Env: NAME_PREFIX, SCALE_FROM, SCALE_STEP, SCALE_TO, plus the adapter's and lib's settings.
import { getAdapter } from '../adapters/index.js';
import { newTimeline, finish, milestone } from '../lib/timeline.js';
import { instanceName } from '../lib/poll.js';
import { createAndWait, change } from '../lib/steps.js';

const MAX_WAIT_S = Number(__ENV.MAX_WAIT_S || 1800);
const FROM = Number(__ENV.SCALE_FROM || 8);
const STEP = Number(__ENV.SCALE_STEP || 8);
const TO = Number(__ENV.SCALE_TO || FROM);

export const options = {
  scenarios: {
    scaleup: { executor: 'per-vu-iterations', vus: 1, iterations: 1, maxDuration: `${MAX_WAIT_S * (2 + Math.ceil((TO - FROM) / STEP)) + 600}s` },
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

// Targets FROM+STEP, FROM+2*STEP, ..., always ending exactly at TO.
export function targets(from, step, to) {
  const out = [];
  for (let n = from + step; n < to; n += step) out.push(n);
  if (to > from) out.push(to);
  return out;
}

function chain(adapter, tl) {
  if (!createAndWait(adapter, tl, FROM)) return tl.final_state;
  let nodes = FROM;
  for (const n of targets(FROM, STEP, TO)) {
    const rec = change(adapter, tl, `scale_${nodes}_to_${n}`, () => adapter.scale(tl.name, n), 'RUNNING');
    rec.from_nodes = nodes;
    rec.to_nodes = n;
    milestone(tl, rec.ok ? `SCALED_${n}` : 'SCALE_FAILED', { seconds: rec.s, detail: rec.detail });
    if (!rec.ok) return 'SCALE_FAILED';
    nodes = n;
  }
  return 'RUNNING';
}

export default function () {
  const adapter = getAdapter();
  const tl = newTimeline(instanceName(__ENV.NAME_PREFIX, 1));
  tl.nodes = FROM;
  let state = 'ERROR';
  try {
    state = chain(adapter, tl);
  } catch (e) {
    tl.error = String(e).slice(0, 300);
  }
  tl.final_state = state;
  finish(tl);
}
