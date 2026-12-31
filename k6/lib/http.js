// Thin client for the console's public API. Every call returns {status, body, ms}.
import http from 'k6/http';

const BASE = (__ENV.CONSOLE_URL || '').replace(/\/+$/, '');
const KEY_HEADER = __ENV.API_KEY_HEADER || 'X-API-KEY';

function headers() {
  const h = { 'Content-Type': 'application/json', Accept: 'application/json' };
  h[KEY_HEADER] = __ENV.API_KEY || '';
  return h;
}

function call(method, path, body, tags) {
  const url = `${BASE}${path}`;
  const params = { headers: headers(), tags: Object.assign({ api: tags || path }, {}), timeout: '60s' };
  const payload = body === undefined || body === null ? null : (typeof body === 'string' ? body : JSON.stringify(body));
  const res = http.request(method, url, payload, params);
  let parsed = null;
  try { parsed = res.body ? JSON.parse(res.body) : null; } catch (_) { parsed = res.body; }
  return { status: res.status, body: parsed, ms: res.timings.duration, raw: res.body };
}

export const api = {
  get: (path, tag) => call('GET', path, null, tag),
  post: (path, body, tag) => call('POST', path, body === undefined ? '' : body, tag),
  del: (path, tag) => call('DELETE', path, null, tag),
  // The same POST sent n times in parallel (http.batch). Returns [{status, body, ms, raw}].
  postParallel: (path, body, n, tag) => {
    const payload = body === undefined || body === null ? '' : (typeof body === 'string' ? body : JSON.stringify(body));
    const params = { headers: headers(), tags: { api: tag || path }, timeout: '60s' };
    const reqs = [];
    for (let i = 0; i < n; i++) reqs.push(['POST', `${BASE}${path}`, payload, params]);
    return http.batch(reqs).map((res) => {
      let parsed = null;
      try { parsed = res.body ? JSON.parse(res.body) : null; } catch (_) { parsed = res.body; }
      return { status: res.status, body: parsed, ms: res.timings.duration, raw: res.body };
    });
  },
};

// "An operation is already in progress on this cluster" (ErrBusy): 409 on REST, FailedPrecondition through the hub.
export function isBusy(res) {
  if (!res || res.status < 400 || res.status >= 500) return false;
  return res.status === 409 || /already in progress|busy/i.test(errorText(res));
}

export function errorText(res) {
  if (!res) return '';
  const b = res.body;
  if (b && typeof b === 'object') return String(b.message || b.error || b.detail || JSON.stringify(b)).slice(0, 300);
  return String(res.raw || '').slice(0, 300);
}
