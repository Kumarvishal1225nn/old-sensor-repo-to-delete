# METADATA HANDLING PATCH

Treats DeviceId, TimeStamp, IMEINumber, Topic, Latitude, Longitude,
FirmwareVersion, PcbVersion, SDcardStatus as static metadata: never
reconstructed, always copied from the nearest valid original row, never NULL.

================================================================================
VERIFICATION OF EXISTING IMPLEMENTATION (before patch)
================================================================================
- Reconstructing all numeric columns?      NO. Allowlist only (CONT_VARS+RAIN_VARS).
- Dynamically selecting columns?            NO. Hardcoded allowlist ∩ present columns.
- Accidentally reconstructing Lat/Long?     NO. Dropped in load_series (never entered engine).
- Accidentally reconstructing metadata?     NO. Same drop.
- BUG: reconstructed rows had metadata NULL  YES — fixed by this patch (req #2).

================================================================================
FILES / FUNCTIONS / EDITS
================================================================================

--------------------------------------------------------------------------------
FILE 1: config.py
FUNCTION: (module level)
LOCATION: after RAIN_VARS (was line 99)
--------------------------------------------------------------------------------
BEFORE:
    RAIN_VARS = ["RainfallHourly", "RainfallDaily", "RainfallWeekly"]

    REF_COL = "CurrentTemperature"   # reference column for gap detection

AFTER:
    RAIN_VARS = ["RainfallHourly", "RainfallDaily", "RainfallWeekly"]

    META_VARS = ["DeviceId", "TimeStamp", "IMEINumber", "Topic",
                 "Latitude", "Longitude", "FirmwareVersion",
                 "PcbVersion", "SDcardStatus"]

    META_COPY_VARS = [c for c in META_VARS if c not in ("DeviceId", "TimeStamp")]

    REF_COL = "CurrentTemperature"   # reference column for gap detection


--------------------------------------------------------------------------------
FILE 2: dynamodb_client.py
FUNCTION: load_series
LOCATION: column-selection block (was lines 224-231)
--------------------------------------------------------------------------------
BEFORE:
    # Coerce weather columns to float.
    wanted = set(config.CONT_VARS + config.RAIN_VARS)
    for col in wanted:
        if col in df.columns:
            df[col] = df[col].map(_to_float)

    keep_cols = ["TimeStamp"] + [c for c in wanted if c in df.columns]
    df = df[keep_cols]
    return df.sort_values("TimeStamp").reset_index(drop=True)

AFTER:
    # Coerce TELEMETRY columns to float. Metadata columns are deliberately NOT
    # coerced and NOT reconstructed — carried through as raw values for copying.
    telemetry = set(config.CONT_VARS + config.RAIN_VARS)
    for col in telemetry:
        if col in df.columns:
            df[col] = df[col].map(_to_float)

    meta_present = [c for c in config.META_COPY_VARS if c in df.columns]
    keep_cols = (["TimeStamp"]
                 + [c for c in telemetry if c in df.columns]
                 + meta_present)
    df = df[keep_cols]
    return df.sort_values("TimeStamp").reset_index(drop=True)


--------------------------------------------------------------------------------
FILE 3: dynamodb_client.py
FUNCTION: write_reconstructed_rows
LOCATION: item-build block (was lines 340-348)
--------------------------------------------------------------------------------
BEFORE:
        if topic:
            item["Topic"] = topic

        wrote_value = False
        for col, val in r["values"].items():
            dec = _to_decimal(val)
            if dec is not None:
                item[col] = dec
                wrote_value = True

AFTER:
        # Copy static metadata from the nearest valid original row (computed
        # upstream). Written verbatim, never reconstructed.
        for mcol, mval in r.get("metadata", {}).items():
            if mval is None:
                continue
            if mcol in ("Latitude", "Longitude"):
                dec = _to_decimal(mval)
                if dec is not None:
                    item[mcol] = dec
            else:
                sval = str(mval)
                if sval.endswith(".0") and sval[:-2].isdigit():
                    sval = sval[:-2]
                item[mcol] = sval

        if topic and "Topic" not in item:
            item["Topic"] = topic

        wrote_value = False
        for col, val in r["values"].items():
            dec = _to_decimal(val)
            if dec is not None:
                item[col] = dec
                wrote_value = True


--------------------------------------------------------------------------------
FILE 4: reconstruction_engine.py
FUNCTION: run_reconstruction
LOCATION: CONT_VARS definition (was line 128)
--------------------------------------------------------------------------------
BEFORE:
    CONT_VARS = [c for c in config.CONT_VARS if c in main.columns]

AFTER:
    CONT_VARS = [c for c in config.CONT_VARS
                 if c in main.columns and c not in config.META_VARS]


--------------------------------------------------------------------------------
FILE 5: reconstruction_engine.py
FUNCTION: run_reconstruction
LOCATION: RAIN_VARS definition (was line 224)
--------------------------------------------------------------------------------
BEFORE:
    RAIN_VARS = [c for c in config.RAIN_VARS if c in main.columns]

AFTER:
    RAIN_VARS = [c for c in config.RAIN_VARS
                 if c in main.columns and c not in config.META_VARS]


--------------------------------------------------------------------------------
FILE 6: reconstruction_engine.py
FUNCTION: run_reconstruction
LOCATION: immediately before "build insert records" loop (was line 255)
--------------------------------------------------------------------------------
BEFORE:
    # ── build insert records: ONLY missing timestamps with usable values ──────
    all_vars = CONT_VARS + RAIN_VARS
    insert_records = []
    for ts in main.index:
        if ts in original_index:
            continue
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
        })

AFTER:
    # ── nearest-original metadata lookup (copied verbatim, never reconstructed)─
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
            continue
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


--------------------------------------------------------------------------------
FILE: main.py
--------------------------------------------------------------------------------
NO CHANGES. Passes insert_records through unchanged; metadata rides inside each
record.

================================================================================
TEST RESULTS (against real results__5_.csv + neighbor.csv via moto DynamoDB)
================================================================================
reconstructed rows: 16
metadata NULL occurrences: 0           (requirement: never NULL — PASS)
rows with reconstructed telemetry: 16  (telemetry IS reconstructed — PASS)
Latitude  distinct values: 1 (copied value)   (copied, not interpolated — PASS)
Longitude distinct values: 1 (copied value)  (copied, not interpolated — PASS)
IMEINumber distinct values: 1 (copied value) (no .0 corruption — PASS)
Idempotency (re-run inserts 0): PASS
Preflight: PASS
