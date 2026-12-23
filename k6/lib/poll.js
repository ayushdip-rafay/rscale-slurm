// Polling helpers shared by every workload type.
import { sleep } from 'k6';

export const POLL_S = Number(__ENV.POLL_S || 5);
export const MAX_WAIT_S = Number(__ENV.MAX_WAIT_S || 1800);

// Calls probe() every POLL_S until it returns {done: true, ...} or MAX_WAIT_S passes.
// Returns the last probe result plus {timedOut}.
export function waitFor(probe, maxWaitS) {
  const deadline = Date.now() + 1000 * (maxWaitS || MAX_WAIT_S);
  let last = { done: false };
  while (Date.now() < deadline) {
    last = probe() || { done: false };
    if (last.done) return Object.assign({ timedOut: false }, last);
    sleep(POLL_S);
  }
  return Object.assign({ timedOut: true }, last);
}

// Instance name: <prefix>-<NNN>, kept under the platform's 40-character limit.
export function instanceName(prefix, index) {
  const n = String(index).padStart(3, '0');
  return `${prefix}-${n}`.slice(0, 40);
}
