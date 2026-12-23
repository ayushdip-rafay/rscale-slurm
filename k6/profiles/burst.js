// S1 burst: N creates sent at the same moment; each instance is polled until RUNNING, FAILED or MAX_WAIT_S.
// Instances are left running: the orchestrator deletes them between steps.
// Env: N, NAME_PREFIX, NODE_COUNT.
import { getAdapter } from '../adapters/index.js';
import { newTimeline, finish } from '../lib/timeline.js';
import { instanceName } from '../lib/poll.js';
import { createAndWait } from '../lib/steps.js';
import exec from 'k6/execution';

const N = Number(__ENV.N || 1);
const MAX_WAIT_S = Number(__ENV.MAX_WAIT_S || 1800);

export const options = {
  scenarios: {
    burst: { executor: 'shared-iterations', vus: N, iterations: N, maxDuration: `${MAX_WAIT_S + 300}s` },
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const adapter = getAdapter();
  const tl = newTimeline(instanceName(__ENV.NAME_PREFIX, exec.scenario.iterationInTest + 1));
  try {
    if (createAndWait(adapter, tl, Number(__ENV.NODE_COUNT || 1))) tl.final_state = 'RUNNING';
  } catch (e) {
    tl.error = String(e).slice(0, 300);
    tl.final_state = tl.final_state || 'ERROR';
  }
  finish(tl);
}
