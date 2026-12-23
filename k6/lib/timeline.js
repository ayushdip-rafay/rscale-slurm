// Per-instance timeline: milestones and phases, printed as one JSON line the orchestrator parses.
// MILESTONE lines are printed live (the orchestrator reacts to them, e.g. S0 calibration on RUNNING);
// one TIMELINE line per instance is printed when its iteration ends.
import { Trend, Rate, Counter } from 'k6/metrics';

export const metrics = {
  createLatency: new Trend('create_latency_ms', true),
  timeToRunning: new Trend('time_to_running_s'),
  createSuccess: new Rate('create_success'),
  reachedRunning: new Rate('reached_running'),
  failed: new Counter('instances_failed'),
  timedOut: new Counter('instances_timed_out'),
  phaseDuration: new Trend('phase_duration_s'),
};

const CTX = {
  run_id: __ENV.RUN_ID || '',
  scenario: __ENV.SCENARIO || '',
  step: __ENV.STEP || '',
  repeat: Number(__ENV.REPEAT || 1),
  type: __ENV.WORKLOAD_TYPE || 'slurm',
};

export function newTimeline(name) {
  return Object.assign({}, CTX, {
    name,
    requested_at: Date.now(),
    accepted_at: null,
    http_status: null,
    running_at: null,
    final_state: null,
    detail: '',
    error: '',
    phases: [],
  });
}

export function milestone(tl, name, extra) {
  const line = Object.assign({ name: tl.name, run_id: tl.run_id, step: tl.step, repeat: tl.repeat, milestone: name, at: Date.now() }, extra || {});
  console.log(`MILESTONE ${JSON.stringify(line)}`);
}

export function phase(tl, name, start, ok, detail) {
  const end = Date.now();
  tl.phases.push({ phase: name, start, end, ok: !!ok, detail: detail || '' });
  metrics.phaseDuration.add((end - start) / 1000, { phase: name });
}

export function finish(tl) {
  console.log(`TIMELINE ${JSON.stringify(tl)}`);
}
