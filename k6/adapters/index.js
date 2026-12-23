// Adapter registry. Add a new workload type by writing its adapter and listing it here.
import { adapter as slurm } from './slurm.js';

const ADAPTERS = { slurm };

export function getAdapter() {
  const type = __ENV.WORKLOAD_TYPE || 'slurm';
  const a = ADAPTERS[type];
  if (!a) throw new Error(`no adapter for WORKLOAD_TYPE=${type}`);
  return a;
}
