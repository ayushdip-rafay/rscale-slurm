// S0 baseline: one instance through its whole life, nothing else running.
// create -> RUNNING -> (hold for calibration) -> scale -> stop -> start -> delete.
// Env: NAME_PREFIX, NODE_COUNT, SCALE_TO, HOLD_S, PRE_DELETE_HOLD_S, plus the adapter's and lib's settings.
// Note: no `return` inside try/finally here; k6's JS engine (sobek) panics on that pattern.
import { sleep } from 'k6';
import { getAdapter } from '../adapters/index.js';
import { newTimeline, finish, milestone } from '../lib/timeline.js';
import { instanceName } from '../lib/poll.js';
import { createAndWait, action, removeAndWait } from '../lib/steps.js';

const MAX_WAIT_S = Number(__ENV.MAX_WAIT_S || 1800);

export const options = {
  scenarios: {
    lifecycle: { executor: 'per-vu-iterations', vus: 1, iterations: 1, maxDuration: `${MAX_WAIT_S * 6 + 600}s` },
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

// Runs the lifecycle up to (not including) delete. Returns the final state.
function lifecycle(adapter, tl) {
  if (!createAndWait(adapter, tl, Number(__ENV.NODE_COUNT || 1))) return tl.final_state;

  const hold = Number(__ENV.HOLD_S || 0);
  if (hold > 0) {
    milestone(tl, 'HOLD', { seconds: hold });
    sleep(hold);
  }
  const scaleTo = Number(__ENV.SCALE_TO || 0);
  if (scaleTo > 0 && !action(adapter, tl, 'scale', () => adapter.scale(tl.name, scaleTo), 'RUNNING')) return 'SCALE_FAILED';
  if (!action(adapter, tl, 'stop', () => adapter.stop(tl.name), 'STOPPED')) return 'STOP_FAILED';
  if (!action(adapter, tl, 'start', () => adapter.start(tl.name), 'RUNNING')) return 'START_FAILED';
  return 'RUNNING';
}

export default function () {
  const adapter = getAdapter();
  const tl = newTimeline(instanceName(__ENV.NAME_PREFIX, 1));
  let state = 'ERROR';
  try {
    state = lifecycle(adapter, tl);
  } catch (e) {
    tl.error = String(e).slice(0, 300);
  }
  tl.final_state = state;
  // Delete is part of the measured lifecycle; the orchestrator's cleanup still sweeps afterwards.
  if (tl.accepted_at) {
    // Operation records disappear with the cluster: give the orchestrator a moment to read them first.
    milestone(tl, 'PRE_DELETE');
    sleep(Number(__ENV.PRE_DELETE_HOLD_S || 8));
    const deleted = removeAndWait(adapter, tl);
    if (state === 'RUNNING') tl.final_state = deleted ? 'DELETED' : 'DELETE_FAILED';
  }
  finish(tl);
}
