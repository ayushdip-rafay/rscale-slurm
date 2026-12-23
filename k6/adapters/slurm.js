// Managed Slurm adapter. The same contract every workload adapter implements:
// create, status, isRunning, scale, stop, start, remove, latestOperation.
// Paths are the console's public API (frontend source/src/actions/Slurm.js, rauto slurm_cluster_keywords.py).
import { api, errorText } from '../lib/http.js';

const PROJECT = __ENV.PROJECT;
const BASE = `/apis/podaas.envmgmt.io/v1/projects/${PROJECT}/slurmclusters`;

// Operations are QUEUED or IN_PROGRESS while active (platform_operations one-active index); anything else is final.
const ACTIVE_OP = ['QUEUED', 'IN_PROGRESS', ''];
const FAILED_OP = /FAIL|CANCEL|ABANDON/;

function users() {
  const key = (__ENV.SSH_PUBLIC_KEY || '').trim();
  if (!key) return [];
  return [{ username: __ENV.SLURM_USER || 'scaleuser', ssh_public_keys: [key] }];
}

function nodeGroup(count) {
  return { name: __ENV.NODE_GROUP || 'gpu', node_class: __ENV.NODE_CLASS, node_count: Number(count) };
}

export const adapter = {
  type: 'slurm',

  create(name, nodeCount) {
    const body = {
      apiVersion: 'podaas.envmgmt.io/v1',
      kind: 'SlurmCluster',
      metadata: { name, project: PROJECT },
      spec: { slurmprofile_name: __ENV.SKU, node_groups: [nodeGroup(nodeCount)], users: users() },
    };
    const res = api.post(`${BASE}?fail-on-exists=true`, body, 'slurm_create');
    return { ok: res.status >= 200 && res.status < 300, status: res.status, ms: res.ms, error: res.status >= 300 ? errorText(res) : '' };
  },

  // {exists, state, detail}
  status(name) {
    const res = api.get(`${BASE}/${name}`, 'slurm_get');
    if (res.status === 404) return { exists: false, state: 'GONE', detail: '' };
    if (res.status >= 300 || !res.body || typeof res.body !== 'object') {
      return { exists: true, state: '', detail: `GET ${res.status}: ${errorText(res)}` };
    }
    const st = res.body.status || {};
    return {
      exists: true,
      state: String(st.workload_status || st.workloadStatus || '').toUpperCase(),
      detail: String(st.status_detail || st.statusDetail || ''),
    };
  },

  // Newest operation on the cluster: {id, type, state, createdAt} or null.
  latestOperation(name) {
    const res = api.get(`${BASE}/${name}/operations?limit=1`, 'slurm_operations');
    if (res.status >= 300 || !res.body) return null;
    const items = res.body.items || [];
    if (!items.length) return null;
    const op = items[0];
    return {
      id: op.id,
      type: String(op.type || ''),
      state: String(op.state || '').toUpperCase(),
      createdAt: op.created_at || op.createdAt || '',
      error: op.error ? JSON.stringify(op.error) : '',
    };
  },

  isTerminalOp(op) {
    return !!op && ACTIVE_OP.indexOf(op.state) < 0;
  },

  isSucceededOp(op) {
    return this.isTerminalOp(op) && !FAILED_OP.test(op.state);
  },

  scale(name, nodeCount) {
    const group = __ENV.NODE_GROUP || 'gpu';
    const res = api.post(`${BASE}/${name}/nodesets/${encodeURIComponent(group)}`, nodeGroup(nodeCount), 'slurm_scale');
    return { ok: res.status < 300, status: res.status, error: res.status >= 300 ? errorText(res) : '' };
  },

  stop(name) {
    const res = api.post(`${BASE}/${name}/stop`, '', 'slurm_stop');
    return { ok: res.status < 300, status: res.status, error: res.status >= 300 ? errorText(res) : '' };
  },

  start(name) {
    const res = api.post(`${BASE}/${name}/start`, '', 'slurm_start');
    return { ok: res.status < 300, status: res.status, error: res.status >= 300 ? errorText(res) : '' };
  },

  remove(name) {
    const res = api.del(`${BASE}/${name}?retain_home=false`, 'slurm_delete');
    return { ok: res.status < 300 || res.status === 404, status: res.status, error: res.status >= 300 && res.status !== 404 ? errorText(res) : '' };
  },
};
