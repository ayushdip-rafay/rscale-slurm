// S1 ramp step: N creates at a fixed rate (one every INTERVAL_S seconds); each is polled until it finishes.
// One rate per k6 run; the orchestrator steps through the rates. Instances are left running for cleanup.
// Env: N, INTERVAL_S, NAME_PREFIX, NODE_COUNT.
import { getAdapter } from '../adapters/index.js';
import { newTimeline, finish } from '../lib/timeline.js';
import { instanceName } from '../lib/poll.js';
import { createAndWait } from '../lib/steps.js';
import exec from 'k6/execution';

const N = Number(__ENV.N || 1);
const INTERVAL_S = Number(__ENV.INTERVAL_S || 5);
const MAX_WAIT_S = Number(__ENV.MAX_WAIT_S || 1800);

export const options = {
  scenarios: {
    ramp: {
      executor: 'constant-arrival-rate',
      rate: 1,
      timeUnit: `${INTERVAL_S}s`,
      // Starts land at t = 0, I, 2I, ... so this duration starts exactly N iterations.
      duration: `${(N - 1) * INTERVAL_S + 1}s`,
      preAllocatedVUs: N,
      maxVUs: N,
      gracefulStop: `${MAX_WAIT_S + 60}s`,
    },
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const idx = exec.scenario.iterationInTest + 1;
  if (idx > N) return;
  const adapter = getAdapter();
  const tl = newTimeline(instanceName(__ENV.NAME_PREFIX, idx));
  try {
    if (createAndWait(adapter, tl, Number(__ENV.NODE_COUNT || 1))) tl.final_state = 'RUNNING';
  } catch (e) {
    tl.error = String(e).slice(0, 300);
    tl.final_state = tl.final_state || 'ERROR';
  }
  finish(tl);
}
