"""
dynamodb_client.py — All DynamoDB access for the Annam reconstruction pipeline.

Responsibilities:
  * Resolve a sensor's table from its MQTT topic.
  * Load a sensor's full time-series with a paginated Query (never a Scan).
  * Look up precomputed neighbors from WS_Spatial_Neighbors.
  * Write reconstructed rows BACK INTO THE SAME table, idempotently:
        - existing (DeviceId, TimeStamp) rows are NEVER overwritten;
        - only genuinely-missing timestamps are inserted;
        - re-running the pipeline is safe (insert-if-absent).

Real-world data quirks handled here:
  * timestamps stored out of order        -> always sort after fetch
  * exact-duplicate timestamps            -> dedup
  * many null / "null" string columns     -> coerced to NaN
  * a DeviceId interleaving two IMEIs      -> optional IMEI filter / auto-pick
"""

import logging
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

import boto3
import pandas as pd
from botocore.config import Config
from boto3.dynamodb.conditions import Key

import config

log = logging.getLogger("annam.dynamo")

# Adaptive retry mode backs off automatically on throttling
# (ProvisionedThroughputExceeded) and transient network errors. max_attempts
# governs retries inside a single API call; the task orchestrator retries the
# whole task on top of that.
_boto_cfg = Config(
    region_name=config.AWS_REGION,
    retries={"max_attempts": 10, "mode": "adaptive"},
    connect_timeout=10,
    read_timeout=60,
)

_session = boto3.session.Session(region_name=config.AWS_REGION)
_dynamo = _session.resource("dynamodb", config=_boto_cfg)

# Cache table resources so we don't rebuild them per sensor.
_table_cache = {}


def _table(name: str):
    if name not in _table_cache:
        _table_cache[name] = _dynamo.Table(name)
    return _table_cache[name]


# ──────────────────────────────────────────────────────────────────────────────
# Table resolution
# ──────────────────────────────────────────────────────────────────────────────
def resolve_table_from_topic(topic: str) -> str:
    """Map an MQTT topic (e.g. 'WS/SSMet_0126/228') to its DynamoDB table.
    Longest matching prefix wins; falls back to DEFAULT_DATA_TABLE."""
    if not topic:
        return config.DEFAULT_DATA_TABLE
    best, best_len = config.DEFAULT_DATA_TABLE, -1
    for prefix, table in config.TOPIC_TO_TABLE.items():
        if topic.startswith(prefix) and len(prefix) > best_len:
            best, best_len = table, len(prefix)
    return best


# ──────────────────────────────────────────────────────────────────────────────
# Type coercion
# ──────────────────────────────────────────────────────────────────────────────
def _to_float(v):
    """DynamoDB numbers arrive as Decimal; nulls / blanks / 'null' -> NaN."""
    if v is None:
        return float("nan")
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, str):
        s = v.strip().lstrip("'")  # some SignalStrength values are stored as "'-49"
        if s == "" or s.lower() == "null":
            return float("nan")
        try:
            return float(s)
        except ValueError:
            return float("nan")
    try:
        return float(v)
    except (TypeError, ValueError):
        return float("nan")


def _to_decimal(x):
    """Convert a python float to a DynamoDB-safe Decimal (rounded, finite)."""
    try:
        d = Decimal(str(round(float(x), 4)))
    except (InvalidOperation, ValueError, TypeError):
        return None
    if d.is_nan() or d.is_infinite():
        return None
    return d


def parse_timestamps(series: pd.Series) -> pd.Series:
    """Auto-detect ISO vs day-first; pick whichever yields fewer NaT."""
    iso = pd.to_datetime(series, errors="coerce")
    day = pd.to_datetime(series, dayfirst=True, errors="coerce")
    return iso if iso.isna().sum() <= day.isna().sum() else day


# ──────────────────────────────────────────────────────────────────────────────
# Neighbor lookup (precomputed — we never compute distances)
# ──────────────────────────────────────────────────────────────────────────────
def get_neighbors(device_topic_key: str):
    """Read one row from WS_Spatial_Neighbors.

    device_topic_key is the PK value, e.g. '228#WS/SSMet_0126/228'.
    Returns up to MAX_NEIGHBORS dicts: [{id, key, topic, dist_km}, ...].
    """
    table = _table(config.NEIGHBORS_TABLE)
    try:
        resp = table.get_item(Key={config.NEIGHBORS_KEY_NAME: device_topic_key})
    except Exception as exc:
        # After adaptive retries are exhausted, degrade gracefully: a sensor can
        # still be partially reconstructed (interpolation + model) with no
        # neighbors, so this is not fatal.
        log.error("Neighbor lookup failed for %s: %s", device_topic_key, exc)
        return []

    item = resp.get("Item")
    if not item:
        log.warning("No neighbor row for key %s", device_topic_key)
        return []

    neighbors = []
    for i in range(1, config.MAX_NEIGHBORS + 1):
        nid = item.get(f"neighbor_{i}_id")
        if not nid:
            continue
        neighbors.append({
            "id": str(item.get(f"neighbor_{i}_raw_id", nid)),
            "key": str(nid),                       # full 'id#topic' form
            "topic": item.get(f"neighbor_{i}_topic", ""),
            "dist_km": _to_float(item.get(f"neighbor_{i}_dist")),
        })
    return neighbors


# ──────────────────────────────────────────────────────────────────────────────
# Reading a sensor's time series (Query + pagination, never Scan)
# ──────────────────────────────────────────────────────────────────────────────
def _query_all(table_name: str, device_id: str, start_ts: str | None,
               max_pages: int = 100000):
    """Page through a full Query for one DeviceId. Returns list of item dicts.

    Raises on hard failure so the caller can retry the whole sensor — a partial
    read would silently corrupt reconstruction, so failing loudly is safer.
    """
    table = _table(table_name)
    cond = Key(config.DATA_PK).eq(str(device_id))
    if start_ts:
        cond = cond & Key(config.DATA_SK).gte(start_ts)

    items, kwargs, pages = [], {"KeyConditionExpression": cond}, 0
    while True:
        try:
            resp = table.query(**kwargs)
        except Exception as exc:
            log.error("Query failed on %s for device %s (page %d): %s",
                      table_name, device_id, pages, exc)
            raise
        items.extend(resp.get("Items", []))
        lek = resp.get("LastEvaluatedKey")
        pages += 1
        if not lek:
            break
        if pages >= max_pages:
            log.warning("Hit max_pages (%d) for device %s in %s; partial read.",
                        max_pages, device_id, table_name)
            break
        kwargs["ExclusiveStartKey"] = lek
    return items


def load_series(device_id: str, table_name: str,
                start_ts: str | None = None) -> pd.DataFrame:
    """Load one sensor's history into a clean DataFrame.

    Returns a frame with a 'TimeStamp' column (parsed) plus the numeric weather
    columns present in that table, sorted, de-duplicated, optionally filtered to
    a single IMEI. Tolerates missing columns.
    """
    raw = _query_all(table_name, device_id, start_ts)
    if not raw:
        log.warning("No rows for device %s in %s", device_id, table_name)
        return pd.DataFrame()

    df = pd.DataFrame(raw)

    # Optional IMEI handling (two-units-per-DeviceId problem).
    if config.IMEI_ATTR in df.columns:
        if config.IMEI_FILTER:
            df = df[df[config.IMEI_ATTR].astype(str) == str(config.IMEI_FILTER)]
        elif config.IMEI_PICK == "most_temperature" and "CurrentTemperature" in df.columns:
            tmp = df.copy()
            tmp["_t"] = tmp["CurrentTemperature"].map(_to_float)
            counts = tmp.dropna(subset=["_t"]).groupby(config.IMEI_ATTR).size()
            if len(counts):
                keep = counts.idxmax()
                df = df[df[config.IMEI_ATTR].astype(str) == str(keep)]

    if df.empty or config.DATA_SK not in df.columns:
        return pd.DataFrame()

    # Parse + clean timestamps.
    df["TimeStamp"] = parse_timestamps(df[config.DATA_SK])
    df = df[df["TimeStamp"].notna()]
    df = df[df["TimeStamp"].dt.year <= 2035]
    if df.empty:
        return pd.DataFrame()

    # Coerce TELEMETRY columns to float. Metadata columns are deliberately NOT
    # coerced and NOT reconstructed — they are carried through as raw values so
    # they can be copied verbatim onto reconstructed rows.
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


# ──────────────────────────────────────────────────────────────────────────────
# Idempotent write-back INTO THE SAME table
# ──────────────────────────────────────────────────────────────────────────────
def get_existing_timestamps(device_id: str, table_name: str,
                            start_ts: str | None = None) -> set:
    """Return the set of TimeStamp SK strings that already exist for this device.

    We project only the sort key, so this is cheap (no large attribute reads).
    Used to guarantee we never insert a row that already exists — the core
    idempotency guard.
    """
    table = _table(table_name)
    cond = Key(config.DATA_PK).eq(str(device_id))
    if start_ts:
        cond = cond & Key(config.DATA_SK).gte(start_ts)

    existing, kwargs = set(), {
        "KeyConditionExpression": cond,
        "ProjectionExpression": "#sk",
        "ExpressionAttributeNames": {"#sk": config.DATA_SK},
    }
    while True:
        resp = table.query(**kwargs)
        for it in resp.get("Items", []):
            existing.add(str(it.get(config.DATA_SK)))
        lek = resp.get("LastEvaluatedKey")
        if not lek:
            break
        kwargs["ExclusiveStartKey"] = lek
    return existing


def write_reconstructed_rows(device_id: str, table_name: str,
                             topic: str, rows: list[dict]) -> dict:
    """Insert reconstructed rows back into the SAME table, idempotently.

    `rows` is a list of dicts produced by reconstruction, each:
        {
          "TimeStamp": <pandas.Timestamp>,
          "values": {col: float, ...},   # reconstructed numeric values
          "method": "interpolation"|"model"|"neighbor",
          "confidence": "High"|"Medium"|"Low",
        }

    Behaviour:
      * Skips any timestamp that already exists in the table (never overwrites).
      * Writes only missing rows, in BatchWriteItem batches of 25.
      * Uses a condition expression on the partition key as a final safety net
        so a row that appeared between our existence-scan and the write is not
        clobbered.
      * Stamps IsReconstructed / ReconstructionMethod / ReconstructionTimestamp
        / ReconstructionConfidence on every inserted row.

    Returns a small summary dict.
    """
    if not rows:
        return {"attempted": 0, "inserted": 0, "skipped_existing": 0, "skipped_empty": 0}

    table = _table(table_name)
    recon_ts_iso = datetime.now(timezone.utc).isoformat()

    # 1. Existence guard — pull current SK set once.
    sks_needed_min = min(r["TimeStamp"] for r in rows).strftime(config.TS_FORMAT)
    existing = get_existing_timestamps(device_id, table_name, start_ts=sks_needed_min)

    inserted = skipped_existing = skipped_empty = 0
    pending = []  # accumulate items, flush in batches of 25

    def _flush(batch):
        """Write a batch with put_item conditions (insert-if-absent)."""
        nonlocal inserted, skipped_existing
        # boto3 batch_writer has no per-item condition support, so for absolute
        # safety we use individual conditional PutItem calls. They are still
        # cheap (1 WCU each for small items) and give us true insert-if-absent.
        for item in batch:
            try:
                table.put_item(
                    Item=item,
                    ConditionExpression="attribute_not_exists(#pk)",
                    ExpressionAttributeNames={"#pk": config.DATA_PK},
                )
                inserted += 1
            except _dynamo.meta.client.exceptions.ConditionalCheckFailedException:
                # Row appeared since our scan — respect existing data.
                skipped_existing += 1

    for r in rows:
        sk = r["TimeStamp"].strftime(config.TS_FORMAT)
        if sk in existing:
            skipped_existing += 1
            continue

        item = {
            config.DATA_PK: str(device_id),
            config.DATA_SK: sk,
            config.FLAG_IS_RECONSTRUCTED: True,
            config.FLAG_METHOD: str(r["method"]),
            config.FLAG_RECON_TS: recon_ts_iso,
            config.FLAG_CONFIDENCE: str(r["confidence"]),
        }
        # Copy static metadata from the nearest valid original row (computed
        # upstream). These are written verbatim and never reconstructed.
        for mcol, mval in r.get("metadata", {}).items():
            if mval is None:
                continue
            # Numeric metadata (Latitude/Longitude) -> Decimal; everything else
            # (IMEINumber, FirmwareVersion, SDcardStatus, Topic) -> string.
            if mcol in ("Latitude", "Longitude"):
                dec = _to_decimal(mval)
                if dec is not None:
                    item[mcol] = dec
            else:
                # String metadata (IMEINumber, FirmwareVersion, SDcardStatus,
                # Topic). Guard against float-typed IDs arriving as "8686...0" by
                # stripping a trailing ".0" when the value is integer-like.
                sval = str(mval)
                if sval.endswith(".0") and sval[:-2].isdigit():
                    sval = sval[:-2]
                item[mcol] = sval

        # Topic from the routing key wins if metadata didn't supply one.
        if topic and "Topic" not in item:
            item["Topic"] = topic

        wrote_value = False
        for col, val in r["values"].items():
            dec = _to_decimal(val)
            if dec is not None:
                item[col] = dec
                wrote_value = True

        if not wrote_value:
            # Nothing usable was reconstructed for this timestamp — don't insert
            # an all-marker row with no data.
            skipped_empty += 1
            continue

        pending.append(item)
        if len(pending) >= config.WRITE_BATCH_SIZE:
            _flush(pending)
            pending = []

    if pending:
        _flush(pending)

    summary = {
        "attempted": len(rows),
        "inserted": inserted,
        "skipped_existing": skipped_existing,
        "skipped_empty": skipped_empty,
    }
    log.info("Device %s -> %s: %s", device_id, table_name, summary)
    return summary
