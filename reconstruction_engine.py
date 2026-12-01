"""
reconstruction_engine.py — The core gap detection + reconstruction pipeline.

Faithful port of the production notebook logic, adapted so its OUTPUT is a list
of reconstructed-row records to be inserted back into the same DynamoDB table
(rather than a CSV / S3 dataset).

Flow:
  1. Detect the dominant sampling interval (robust mode, tolerant of drift).
  2. Round originals to the grid, dedup, build the complete expected timeline.
  3. Detect missing timestamps from the timeline (NOT from existing NaN rows).
  4. Classify each gap by length:
        <= 3 intervals  -> linear (time) interpolation
        4 .. 12         -> per-variable model reconstruction (LightGBM primary)
        > 12            -> neighbor-assisted reconstruction
  5. Apply rainfall zero-fill + continuity correction.
  6. Emit ONLY the missing timestamps as insert records; original rows are
     never touched or re-emitted.
"""

import logging

import numpy as np
import pandas as pd

import config
import feature_engineering as fe
import model_engine
import neighbor_engine as nbr

log = logging.getLogger("recon.reconstruct")


# ──────────────────────────────────────────────────────────────────────────────
# Interval detection
# ──────────────────────────────────────────────────────────────────────────────
def detect_interval_min(timestamps, fallback=config.DEFAULT_INTERVAL_MIN):
    """Detect the dominant sampling interval (minutes) robustly via the mode of
    positive consecutive gaps. Tolerates drift (4m57s, 5m02s round to 5min)."""
    ts = pd.Series(pd.to_datetime(timestamps, errors="coerce")).dropna()
    ts = ts.drop_duplicates().sort_values()
    if len(ts) < 2:
        return float(fallback), f"{int(fallback)}min"
    gaps = ts.diff().dt.total_seconds().div(60).dropna()
    gaps = gaps[gaps > 0]
    if gaps.empty:
        return float(fallback), f"{int(fallback)}min"
    mode_vals = gaps.round(0).mode()  # round to whole minutes to absorb drift
    if mode_vals.empty:
        return float(fallback), f"{int(fallback)}min"
    interval = float(mode_vals.iloc[0])
    if interval <= 0:
        return float(fallback), f"{int(fallback)}min"
    freq = f"{int(round(interval))}min"
    return interval, freq


def run_reconstruction(target_df: pd.DataFrame, neighbor_frames: list) -> dict:
    """Run the full pipeline for one sensor.

    target_df       : cleaned target frame (TimeStamp + weather columns)
    neighbor_frames : list of {id, dist_km, df}

    Returns dict:
      {
        "interval_min": float,
        "insert_records": [ {TimeStamp, values, method, confidence}, ... ],
        "reports": {audit, model_selection, neighbor_quality}  # DataFrames
      }
    Only MISSING timestamps appear in insert_records.
    """
    REF = config.REF_COL
    dist_lookup = {n["id"]: n["dist_km"] for n in neighbor_frames}

    # ── interval detection ────────────────────────────────────────────────────
    try:
        INTERVAL_MIN, FREQ = detect_interval_min(target_df["TimeStamp"])
    except Exception:
        INTERVAL_MIN, FREQ = float(config.DEFAULT_INTERVAL_MIN), f"{config.DEFAULT_INTERVAL_MIN}min"
    log.info("Detected interval: %g min (freq=%s)", INTERVAL_MIN, FREQ)

    # ── round originals to grid, dedup ────────────────────────────────────────
    df = target_df.copy()
    df["TimeStamp"] = df["TimeStamp"].dt.round(FREQ)
    df = (df.sort_values("TimeStamp")
            .drop_duplicates("TimeStamp", keep="first")
            .reset_index(drop=True))
    if df.empty or REF not in df.columns:
        raise ValueError("Target has no usable rows or missing reference column.")

    # ── complete expected timeline -> missing timestamps come from time gaps ──
    timeline = pd.date_range(df["TimeStamp"].min(), df["TimeStamp"].max(), freq=FREQ)
    main = df.set_index("TimeStamp").reindex(timeline)
    main.index.name = "TimeStamp"

    # Remember which timestamps are ORIGINAL (present before reindex) — these
    # must never be emitted as inserts.
    original_mask = main[REF].notna().copy()
    original_index = set(main.index[original_mask])

    # ── gap classification by length ──────────────────────────────────────────
    is_miss = main[REF].isna()
    groups = (is_miss != is_miss.shift()).cumsum()[is_miss]
    gsizes = groups.value_counts()

    iso_idx, med_blocks, long_blocks = set(), [], []
    gap_size_map = {}
    for gid, size in gsizes.items():
        block = sorted(groups[groups == gid].index)
        for ts in block:
            gap_size_map[ts] = int(size)
        if size <= config.ISO_MAX:
            iso_idx.update(block)
        elif size <= config.MED_MAX:
            med_blocks.append(block)
        else:
            long_blocks.append(block)

    # ── attach aligned neighbor features (merge_asof, interval-tolerant) ──────
    neighbor_ids, neighbor_quality, aligned_neighbors = nbr.attach_neighbor_features(
        main, timeline, FREQ, neighbor_frames)
    reliability = nbr.compute_reliability(main, REF, neighbor_ids)

    # ── tracking columns ──────────────────────────────────────────────────────
    main["imputation_method"] = np.where(main[REF].notna(), "original", "unresolved")
    main["confidence_level"] = np.where(main[REF].notna(), "High", "unknown")

    # Telemetry only. Explicitly exclude metadata so a metadata column can never
    # be interpolated / modelled / neighbor-filled, even if mislisted upstream.
    CONT_VARS = [c for c in config.CONT_VARS
                 if c in main.columns and c not in config.META_VARS]

    # ── TIER 1: isolated gaps (<=3) -> time interpolation ─────────────────────
    iso_pos = pd.Series(False, index=main.index)
    for ts in iso_idx:
        iso_pos[ts] = True
    for col in CONT_VARS:
        # Protect non-isolated NaNs from being filled by interpolation here.
        non_iso = main[col].isna() & ~iso_pos
        main.loc[non_iso, col] = -99999.0
        main[col] = (main[col].replace(-99999.0, np.nan)
                              .interpolate(method="time", limit=config.ISO_MAX,
                                           limit_area="inside"))
        main.loc[non_iso & main[col].notna(), col] = np.nan
    iso_filled = iso_pos & main[REF].notna()
    main.loc[iso_filled, "imputation_method"] = "interpolation"
    main.loc[iso_filled, "confidence_level"] = "High"

    # ── train per-variable models (LightGBM primary, RF fallback) ─────────────
    model_selection, selection_rows = {}, []
    for col in CONT_VARS:
        feat = fe.build_features(main, col, neighbor_ids)
        train_mask = ((main["imputation_method"] == "original")
                      & main[col].notna() & feat.notna().all(axis=1))
        X, y = feat[train_mask], main.loc[train_mask, col]
        model, name, scores = model_engine.train_best_model(X, y)
        if model is not None:
            model_selection[col] = (model, feat.columns.tolist())
            row = {"variable": col, "best_model": name}
            if isinstance(scores, dict):
                row.update(scores)
            selection_rows.append(row)

    # ── TIER 2: medium gaps (4..12) -> iterative model fill ───────────────────
    hour_arr = main.index.hour.to_numpy()
    day_arr = main.index.day.to_numpy()
    weekday_arr = main.index.dayofweek.to_numpy()
    month_arr = main.index.month.to_numpy()
    hsin = np.sin(2 * np.pi * hour_arr / 24); hcos = np.cos(2 * np.pi * hour_arr / 24)
    wsin = np.sin(2 * np.pi * weekday_arr / 7); wcos = np.cos(2 * np.pi * weekday_arr / 7)
    pos_of = {ts: i for i, ts in enumerate(main.index)}

    for col in CONT_VARS:
        if col not in model_selection:
            continue
        model, feat_cols = model_selection[col]
        feat = fe.build_features(main, col, neighbor_ids)
        nbr_cols = [c for c in feat_cols if any(c.endswith(f"_{nid}") for nid in neighbor_ids)]
        train_mask = ((main["imputation_method"] == "original")
                      & main[col].notna() & feat.notna().all(axis=1))
        med_defaults = feat[train_mask].median().to_dict()
        work = main[col].to_numpy(copy=True)
        nbr_arr = {c: main[c].to_numpy() for c in nbr_cols}
        lo, hi = config.CLIP.get(col, (-np.inf, np.inf))

        for block in med_blocks:
            for ts in block:
                p = pos_of[ts]
                feat_row = {
                    "hour": hour_arr[p], "day": day_arr[p],
                    "weekday": weekday_arr[p], "month": month_arr[p],
                    "hour_sin": hsin[p], "hour_cos": hcos[p],
                    "weekday_sin": wsin[p], "weekday_cos": wcos[p],
                    "lag_1": work[p - 1] if p >= 1 else np.nan,
                    "lag_2": work[p - 2] if p >= 2 else np.nan,
                    "lag_3": work[p - 3] if p >= 3 else np.nan,
                    "rolling_mean": np.nanmean(work[max(0, p - 6):p]) if p > 0 else np.nan,
                    "rolling_std": np.nanstd(work[max(0, p - 6):p]) if p > 0 else np.nan,
                }
                for c in nbr_cols:
                    feat_row[c] = nbr_arr[c][p]
                arr = np.array([feat_row.get(c, med_defaults.get(c, 0.0))
                                for c in feat_cols], dtype=float)
                for i, c in enumerate(feat_cols):
                    if np.isnan(arr[i]):
                        arr[i] = med_defaults.get(c, 0.0)
                pred = float(np.clip(model.predict(arr.reshape(1, -1))[0], lo, hi))
                work[p] = pred
                main.loc[ts, col] = pred
                main.loc[ts, "imputation_method"] = "model"
                main.loc[ts, "confidence_level"] = "Medium"

    # ── TIER 3: long gaps (>12) -> neighbor-assisted ──────────────────────────
    for block in long_blocks:
        for col in CONT_VARS:
            vals, method, conf = nbr.reconstruct_long_gap(
                block, col, main, timeline, aligned_neighbors,
                neighbor_ids, reliability, dist_lookup)
            for i, ts in enumerate(sorted(block)):
                if not np.isnan(vals[i]):
                    main.loc[ts, col] = vals[i]
                    if main.loc[ts, "imputation_method"] in ("unresolved",):
                        main.loc[ts, "imputation_method"] = method
                        main.loc[ts, "confidence_level"] = conf

    # ── rainfall: conservative zero-fill on missing rows ──────────────────────
    RAIN_VARS = [c for c in config.RAIN_VARS
                 if c in main.columns and c not in config.META_VARS]
    for col in RAIN_VARS:
        for ts in main.index[main[col].isna() & ~original_mask]:
            pos = main.index.get_loc(ts)
            win = main.iloc[max(0, pos - 3):min(len(main), pos + 4)]
            nbr_vals = [main.loc[ts, f"RainH_{nid}"] for nid in neighbor_ids
                        if f"RainH_{nid}" in main.columns]
            nbr_dry = all(pd.isna(v) or v == 0 for v in nbr_vals)
            if win[col].fillna(0).max() == 0 and nbr_dry:
                main.loc[ts, col] = 0.0

    # ── continuity correction on reconstructed rows ───────────────────────────
    non_orig = main["imputation_method"] != "original"
    for col, thresh in config.JUMP.items():
        if col not in main.columns:
            continue
        dprev = (main[col] - main[col].shift(1)).abs()
        dnext = (main[col] - main[col].shift(-1)).abs()
        bad = non_orig & ((dprev > thresh) | (dnext > thresh))
        for ts in main.index[bad]:
            pos = main.index.get_loc(ts)
            nb_vals = [main.iloc[pos - 1][col] if pos > 0 else np.nan,
                       main.iloc[pos + 1][col] if pos < len(main) - 1 else np.nan]
            nb_vals = [v for v in nb_vals if not pd.isna(v)]
            if nb_vals:
                main.loc[ts, col] = 0.6 * main.loc[ts, col] + 0.4 * np.mean(nb_vals)

    # ── nearest-original metadata lookup (copied verbatim, never reconstructed)─
    # Build a frame of metadata from ORIGINAL rows only, then for each missing
    # timestamp pick the nearest original row's metadata via merge_asof. This
    # guarantees metadata on a reconstructed row is copied, never NULL.
    meta_cols = [c for c in config.META_COPY_VARS if c in df.columns]
    meta_lookup = {}
    if meta_cols:
        meta_src = (df[["TimeStamp"] + meta_cols]
                    .dropna(subset=["TimeStamp"])
                    .sort_values("TimeStamp"))
        missing_ts = [ts for ts in main.index if ts not in original_index]
        if missing_ts and not meta_src.empty:
            tgt = pd.DataFrame({"TimeStamp": pd.DatetimeIndex(missing_ts)}).sort_values("TimeStamp")
            merged = pd.merge_asof(tgt, meta_src, on="TimeStamp", direction="nearest")
            for _, mrow in merged.iterrows():
                meta_lookup[mrow["TimeStamp"]] = {
                    c: mrow[c] for c in meta_cols if pd.notna(mrow[c])
                }

    # ── build insert records: ONLY missing timestamps with usable values ──────
    all_vars = CONT_VARS + RAIN_VARS
    insert_records = []
    for ts in main.index:
        if ts in original_index:
            continue  # never touch / re-emit original rows
        method = main.loc[ts, "imputation_method"]
        if method in ("original", "unresolved"):
            continue
        values = {}
        for col in all_vars:
            v = main.loc[ts, col]
            if pd.notna(v):
                values[col] = float(v)
        if not values:
            continue
        insert_records.append({
            "TimeStamp": ts,
            "values": values,
            "method": method,
            "confidence": main.loc[ts, "confidence_level"],
            "metadata": meta_lookup.get(ts, {}),
        })

    # ── audit report ──────────────────────────────────────────────────────────
    audit_rows = []
    for col in all_vars:
        if col in main.columns:
            audit_rows.append({
                "variable": col,
                "original": int((main["imputation_method"] == "original").sum()),
                "interpolation": int((main["imputation_method"] == "interpolation").sum()),
                "model": int((main["imputation_method"] == "model").sum()),
                "neighbor": int((main["imputation_method"] == "neighbor").sum()),
                "still_missing": int(main[col].isna().sum()),
            })

    return {
        "interval_min": INTERVAL_MIN,
        "insert_records": insert_records,
        "reports": {
            "audit_report": pd.DataFrame(audit_rows),
            "model_selection_report": pd.DataFrame(selection_rows),
            "neighbor_quality_report": pd.DataFrame(neighbor_quality),
        },
    }
