// Managed Slurm adapter. The same contract every workload adapter implements:
// create, status, isRunning, scale, stop, start, remove, latestOperation.
// Slurm-only day-2 calls (S3): applyUser, deleteUser, listUsers, updateImage, listNodes, nodeAction, scaleParallel.
// Paths are the console's public API (frontend source/src/actions/Slurm.js, rauto slurm_cluster_keywords.py).
import { api, errorText, isBusy } from '../lib/http.js';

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

// {ok, status, ms, busy, error} for a write call.
function result(res) {
  return { ok: res.status < 300, status: res.status, ms: res.ms, busy: isBusy(res), error: res.status >= 300 ? errorText(res) : '' };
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
    return result(res);
  },

  // n identical scale requests at the same moment (one-change-per-cluster check). Returns one result per request.
  scaleParallel(name, nodeCount, n) {
    const group = __ENV.NODE_GROUP || 'gpu';
    return api.postParallel(`${BASE}/${name}/nodesets/${encodeURIComponent(group)}`, nodeGroup(nodeCount), n, 'slurm_scale').map(result);
  },

  applyUser(name, username) {
    const key = (__ENV.SSH_PUBLIC_KEY || '').trim();
    const res = api.post(`${BASE}/${name}/users/${encodeURIComponent(username)}`, { username, ssh_public_keys: key ? [key] : [] }, 'slurm_user_apply');
    return result(res);
  },

  deleteUser(name, username) {
    const res = api.del(`${BASE}/${name}/users/${encodeURIComponent(username)}`, 'slurm_user_delete');
    return Object.assign(result(res), { ok: res.status < 300 || res.status === 404 });
  },

  // Usernames on the cluster, or null when the list could not be read.
  listUsers(name) {
    const res = api.get(`${BASE}/${name}/users`, 'slurm_users');
    if (res.status >= 300 || !res.body) return null;
    const items = Array.isArray(res.body) ? res.body : (res.body.items || res.body.users || []);
    return items.map((u) => (typeof u === 'string' ? u : (u.username || (u.spec || {}).username || ''))).filter(Boolean);
  },

  // body: {image, force, drain_timeout}; no image = the newest release of the cluster's image option.
  updateImage(name, body) {
    const res = api.post(`${BASE}/${name}/update-image`, body || {}, 'slurm_update_image');
    return result(res);
  },

  // Live nodes: [{node, group, state}] (node = host name, the name node actions take), or null when unreadable.
  listNodes(name) {
    const res = api.get(`${BASE}/${name}/nodes`, 'slurm_nodes');
    if (res.status >= 300 || !res.body) return null;
    const items = Array.isArray(res.body) ? res.body : (res.body.items || res.body.nodes || []);
    return items.map((n) => ({
      node: n.node_name || n.nodeName || n.slurm_node || n.slurmNode || n.name || '',
      group: n.node_group || n.nodeGroup || '',
      state: String(n.state || n.slurm_state || n.slurmState || ''),
    }));
  },

  // action: drain | resume | replace.
  nodeAction(name, node, action, body) {
    const res = api.post(`${BASE}/${name}/nodes/${encodeURIComponent(node)}/${action}`, body || '', `slurm_node_${action}`);
    return result(res);
  },

  stop(name) {
    const res = api.post(`${BASE}/${name}/stop`, '', 'slurm_stop');
    return result(res);
  },

  start(name) {
    const res = api.post(`${BASE}/${name}/start`, '', 'slurm_start');
    return result(res);
  },

  remove(name) {
    const res = api.del(`${BASE}/${name}?retain_home=false`, 'slurm_delete');
    return { ok: res.status < 300 || res.status === 404, status: res.status, error: res.status >= 300 && res.status !== 404 ? errorText(res) : '' };
  },
};
