// hub-v11: how many of the newest lectures the boot warmer pins at startup. An explicit PP_WARM_NEWEST wins
// (0 really means off: the old Number(...) || 40 turned 0 into 40). Without it, weak boxes (1 vCPU, PP_LOW_CPU=1,
// download nodes) skip the warmer entirely: the warm loop pinned such a box at 100% CPU and starved streams.
export function ppBootWarmCount(env: any = process.env, cpus = 1): number {
  const raw = String(env.PP_WARM_NEWEST ?? '').trim();
  if (raw) return Math.min(500, Math.max(0, Math.floor(Number(raw) || 0)));
  if (cpus <= 1 || env.PP_LOW_CPU === '1' || env.PP_DOWNLOAD_NODE === '1') return 0;
  return 40;
}
