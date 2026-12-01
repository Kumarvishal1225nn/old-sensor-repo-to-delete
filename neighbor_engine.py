"""
neighbor_engine.py — Neighbor alignment and long-gap reconstruction.

Two responsibilities:

1. align_neighbor()
   Align a neighbor sensor's series onto the target's regular timeline even
   when the neighbor samples at a DIFFERENT interval (e.g. target 5-min,
   neighbor 10-min). Uses pandas.merge_asof with a nearest match and a
   tolerance, so each target slot picks the closest-in-time neighbor reading
   rather than requiring identical timestamps.

2. reconstruct_long_gap()
   Reconstruct a long gap (> MED_MAX intervals) by blending the available
   neighbors. Each neighbor's shape across the gap is anchored to the target's
   last-known value before the gap and first-known value after it, then
   neighbors are combined with weights = reliability * (1/distance) * coverage.
"""

import logging

import numpy as np
import pandas as pd

import config

log = logging.getLogger("recon.neighbor")


def align_neighbor(neighbor_df: pd.DataFrame, timeline: pd.DatetimeIndex,
                   freq: str) -> pd.DataFrame:
    """Align a neighbor frame onto `timeline`, tolerant of a different interval.

    Returns a frame indexed by `timeline` with the neighbor's weather columns,
    each target slot filled from the nearest neighbor reading within one
    interval's tolerance (so a 10-min neighbor still populates a 5-min target).
    """
    if neighbor_df is None or neighbor_df.empty:
        return pd.DataFrame(index=timeline)

    nd = neighbor_df.copy()
    nd = (nd.dropna(subset=["TimeStamp"])
            .drop_duplicates("TimeStamp")
            .sort_values("TimeStamp"))

    # Tolerance = one timeline interval; merge_asof needs a Timedelta.
    step = (timeline[1] - timeline[0]) if len(timeline) > 1 else pd.Timedelta(freq)
    tol = step  # nearest reading within one full interval

    target = pd.DataFrame({"TimeStamp": timeline})
    merged = pd.merge_asof(
        target, nd, on="TimeStamp", direction="nearest", tolerance=tol,
    )
    merged = merged.set_index("TimeStamp")
    merged.index = timeline
    return merged


def attach_neighbor_features(main: pd.DataFrame, timeline: pd.DatetimeIndex,
                             freq: str, neighbor_frames: list) -> tuple:
    """Align every neighbor and attach its short-feature columns to `main`.

    Returns (loaded_neighbor_ids, neighbor_quality_rows, aligned_frames_by_id).
    """
    aligned, quality, loaded_ids = {}, [], []

    def _classify(series):
        m = series.isna()
        g = (m != m.shift()).cumsum()[m]
        s = g.value_counts()
        iso = int((s <= config.ISO_MAX).sum())
        med = int(((s > config.ISO_MAX) & (s <= config.MED_MAX)).sum())
        lng = int((s > config.MED_MAX).sum())
        return iso, med, lng

    for n in neighbor_frames:
        nid, nd_raw = n["id"], n["df"]
        if nd_raw is None or nd_raw.empty:
            continue
        nd = align_neighbor(nd_raw, timeline, freq)
        aligned[nid] = nd
        loaded_ids.append(nid)

        if "CurrentTemperature" in nd.columns:
            present = int(nd["CurrentTemperature"].notna().sum())
            iso_n, med_n, long_n = _classify(nd["CurrentTemperature"])
            quality.append({
                "neighbor": nid,
                "dist_km": n.get("dist_km"),
                "rows_present": present,
                "coverage_pct": round(100 * present / max(len(timeline), 1), 2),
                "isolated_gaps": iso_n, "medium_gaps": med_n, "long_gaps": long_n,
            })

        for orig, short in config.NEIGHBOR_FEATURE_MAP.items():
            if orig in nd.columns:
                main[f"{short}_{nid}"] = nd[orig].values

    return loaded_ids, quality, aligned


def compute_reliability(main: pd.DataFrame, ref_col: str,
                        neighbor_ids: list) -> dict:
    """Score each neighbor by coverage + how well it covers the target's gaps."""
    target_present = main[ref_col].notna()
    target_miss = ~target_present
    miss_total = max(int(target_miss.sum()), 1)
    rel = {}
    for nid in neighbor_ids:
        col = f"Temp_{nid}"
        if col not in main.columns:
            rel[nid] = 0.0
            continue
        nbr_present = main[col].notna()
        coverage = float(nbr_present.mean())
        overlap = float((nbr_present & target_miss).sum()) / miss_total
        rel[nid] = round(0.6 * coverage + 0.4 * overlap, 4)
    return rel


def reconstruct_long_gap(gap_ts, col, main, timeline, aligned_neighbors,
                         neighbor_ids, reliability, dist_lookup):
    """Reconstruct one long gap for one column by blending neighbors.

    Returns (values_array, method, confidence). method is "neighbor" when at
    least one neighbor contributed, else "unresolved".
    """
    block_ts = sorted(gap_ts)
    sp = timeline.get_loc(block_ts[0])
    ep = timeline.get_loc(block_ts[-1])
    size = len(block_ts)

    # Target anchors either side of the gap.
    p = main.iloc[sp - 1][col] if sp > 0 else np.nan
    n = main.iloc[ep + 1][col] if ep < len(timeline) - 1 else np.nan

    inv_dist = {nid: (1.0 / dist_lookup[nid]) if dist_lookup.get(nid) else 0.0
                for nid in neighbor_ids}

    recs, wts = {}, {}
    for nid in neighbor_ids:
        nd = aligned_neighbors.get(nid)
        if nd is None or col not in nd.columns:
            continue
        npv = nd.iloc[sp - 1][col] if sp > 0 else np.nan
        nnv = nd.iloc[ep + 1][col] if ep < len(timeline) - 1 else np.nan
        ng = nd.loc[block_ts, col].values
        cov = int(np.sum(~np.isnan(ng)))
        if cov == 0:
            continue

        nf = np.concatenate([[npv], ng, [nnv]])
        v = ng[~np.isnan(ng)]
        if np.isnan(nf[0]):
            nf[0] = v[0] if len(v) else np.nan
        if np.isnan(nf[-1]):
            nf[-1] = v[-1] if len(v) else np.nan
        if np.isnan(nf[0]) or np.isnan(nf[-1]):
            continue

        ni = pd.Series(nf).interpolate().values
        mn, mx = ni.min(), ni.max()
        if not np.isnan(p) and not np.isnan(n):
            # Anchor the neighbor's SHAPE to the target's endpoints.
            fracs = (np.linspace(0, 1, size + 2) if abs(mx - mn) < 0.3
                     else (ni - mn) / (mx - mn))
            recon = p + fracs[1:-1] * (n - p)
        else:
            recon = ni[1:-1]

        recs[nid] = recon
        wts[nid] = reliability.get(nid, 0.0) * inv_dist.get(nid, 0.0) * (cov / size)

    if not recs:
        return np.full(size, np.nan), "unresolved", "unknown"

    total_w = sum(wts.values()) or 1.0
    blended = sum(recs[k] * wts[k] / total_w for k in recs)
    lo, hi = config.CLIP.get(col, (-np.inf, np.inf))
    blended = np.clip(blended, lo, hi)
    conf = "Medium" if len(recs) >= 2 else "Low"
    return blended, "neighbor", conf
