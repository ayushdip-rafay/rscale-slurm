// Type-agnostic steps built on an adapter. Each records its phase on the timeline.
import { metrics, milestone, phase } from './timeline.js';
import { waitFor } from './poll.js';

// Create and wait for RUNNING. Returns true when the instance reached RUNNING.
export function createAndWait(adapter, tl, nodeCount) {
  const t0 = Date.now();
  const res = adapter.create(tl.name, nodeCount);
  tl.http_status = res.status;
  metrics.createLatency.add(res.ms);
  metrics.createSuccess.add(res.ok);
  if (!res.ok) {
    tl.error = res.error;
    tl.final_state = 'REFUSED';
    phase(tl, 'create', t0, false, `HTTP ${res.status}: ${res.error}`);
    metrics.reachedRunning.add(false);
    return false;
  }
  tl.accepted_at = Date.now();
  milestone(tl, 'ACCEPTED');
  const w = waitState(adapter, tl.name, ['RUNNING'], ['FAILED']);
  tl.detail = w.detail || '';
  if (w.state === 'RUNNING') {
    tl.running_at = Date.now();
    metrics.timeToRunning.add((tl.running_at - tl.requested_at) / 1000);
    metrics.reachedRunning.add(true);
    phase(tl, 'create', t0, true);
    milestone(tl, 'RUNNING');
    return true;
  }
  tl.final_state = w.timedOut ? 'TIMEOUT' : (w.state || 'UNKNOWN');
  if (w.timedOut) metrics.timedOut.add(1); else metrics.failed.add(1);
  metrics.reachedRunning.add(false);
  phase(tl, 'create', t0, false, tl.detail);
  milestone(tl, tl.final_state, { detail: tl.detail });
  return false;
}

export function waitState(adapter, name, want, failOn) {
  return waitFor(() => {
    const s = adapter.status(name);
    if (want.indexOf(s.state) >= 0) return { done: true, state: s.state, detail: s.detail };
    if ((failOn || []).indexOf(s.state) >= 0) return { done: true, state: s.state, detail: s.detail };
    return { done: false, state: s.state, detail: s.detail };
  });
}

// Wait until the newest operation is terminal and is not `beforeId`.
export function waitOperation(adapter, name, beforeId) {
  return waitFor(() => {
    const op = adapter.latestOperation(name);
    if (op && op.id !== beforeId && adapter.isTerminalOp(op)) return { done: true, op };
    return { done: false, op };
  });
}

// Run a day-2 action, wait for its operation and the wanted state. Records one phase.
export function action(adapter, tl, phaseName, fn, wantState) {
  const before = adapter.latestOperation(tl.name);
  const t0 = Date.now();
  const res = fn();
  if (!res.ok) {
    phase(tl, phaseName, t0, false, `HTTP ${res.status}: ${res.error}`);
    return false;
  }
  const op = waitOperation(adapter, tl.name, before ? before.id : '');
  const opOk = !op.timedOut && op.op && adapter.isSucceededOp(op.op);
  const st = waitState(adapter, tl.name, [wantState], ['FAILED']);
  const ok = opOk && st.state === wantState && !st.timedOut;
  phase(tl, phaseName, t0, ok, ok ? '' : `op=${op.op ? op.op.state : 'none'} state=${st.state} ${st.detail || ''}`);
  return ok;
}

export function removeAndWait(adapter, tl) {
  const t0 = Date.now();
  const res = adapter.remove(tl.name);
  if (!res.ok) {
    phase(tl, 'delete', t0, false, `HTTP ${res.status}: ${res.error}`);
    return false;
  }
  const w = waitFor(() => {
    const s = adapter.status(tl.name);
    return { done: !s.exists, state: s.state };
  });
  phase(tl, 'delete', t0, !w.timedOut);
  return !w.timedOut;
}

// Seconds to wait for a write to open an operation before treating it as synchronous (or a no-op: a cluster
// already on the target image, a user change that renders without a ticket).
const OP_APPEAR_S = Number(__ENV.OP_APPEAR_S || 30);

// One timed day-2 change: send it, wait for the operation it opens (if any) to finish, then for wantState.
// Returns and records {action, start, end, s, ok, http_status, busy, op_type, op_state, op_id, detail}.
// Busy refusals are recorded as such (ok=false, busy=true): the caller decides whether one was expected.
export function change(adapter, tl, actionName, fn, wantState) {
  const before = adapter.latestOperation(tl.name);
  const beforeId = before ? before.id : '';
  const t0 = Date.now();
  const res = fn();
  const rec = { action: actionName, start: t0, end: null, s: null, ok: false, http_status: res.status, busy: !!res.busy,
                op_type: '', op_state: '', op_id: '', detail: '' };
  if (!res.ok) {
    rec.detail = `HTTP ${res.status}: ${res.error || ''}`.slice(0, 300);
    return close(tl, rec);
  }
  const tAfter = Date.now();
  // A new operation shows up within a few seconds when the change runs as a ticket.
  const appeared = waitFor(() => {
    const op = adapter.latestOperation(tl.name);
    return { done: !!op && op.id !== beforeId, op };
  }, OP_APPEAR_S);
  let opOk = true;
  if (!appeared.timedOut && appeared.op) {
    const w = waitOperation(adapter, tl.name, beforeId);
    const op = w.op || appeared.op;
    rec.op_id = op.id; rec.op_type = op.type; rec.op_state = op.state;
    opOk = !w.timedOut && adapter.isSucceededOp(op);
    if (!opOk) rec.detail = `op ${op.type} ${w.timedOut ? 'timed out' : op.state} ${op.error || ''}`.slice(0, 300);
  } else {
    // No ticket: the change was done when the call returned (the wait for an operation is not part of it).
    rec.op_type = 'NONE';
    rec.sync_end = tAfter;
  }
  if (wantState) {
    const st = waitState(adapter, tl.name, [wantState], ['FAILED']);
    if (st.state !== wantState || st.timedOut) {
      opOk = false;
      rec.detail = (rec.detail ? rec.detail + '; ' : '') + `state=${st.state}${st.timedOut ? ' (timed out)' : ''} ${st.detail || ''}`.slice(0, 300);
    }
  }
  rec.ok = opOk;
  return close(tl, rec);
}

function close(tl, rec) {
  rec.end = rec.ok && rec.sync_end ? rec.sync_end : Date.now();
  delete rec.sync_end;
  rec.s = (rec.end - rec.start) / 1000;
  (tl.changes = tl.changes || []).push(rec);
  phase(tl, rec.action, rec.start, rec.ok, rec.detail);
  return rec;
}
