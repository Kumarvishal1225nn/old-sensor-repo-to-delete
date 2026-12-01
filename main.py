"""
main.py — Entrypoint. Reconstructs gaps for sensors and writes the missing rows
BACK INTO THE SAME DynamoDB table they came from.

One process reconstructs every sensor sequentially (the scheduled Fargate task
runs this once weekly), so the container pull and the heavy library imports are
paid ONCE rather than ~143 times. A failure in one sensor is caught and recorded;
the rest still run.

Sensor list comes from WS_Spatial_Neighbors (its PK is 'deviceId_topic', i.e.
'<id>#<topic>'), which already enumerates every sensor.

Usage:
    python main.py                       # process every sensor
    python main.py --limit 5             # smoke test on first 5
    python main.py --keys "228#WS/SSMet_0126/228"   # explicit subset
    python main.py --dry-run             # reconstruct but DO NOT write
"""

import argparse
import logging
import time
import warnings
from datetime import datetime, timezone

import boto3

import config
import dynamodb_client as ddb
import reconstruction_engine as engine
import preflight

# sklearn emits a benign "X does not have valid feature names" warning when a
# model trained on a named DataFrame predicts on a numpy array. Harmless, but
# across 143 sensors it floods CloudWatch (and costs). Silence just that one.
warnings.filterwarnings(
    "ignore", message="X does not have valid feature names", category=UserWarning,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logging.getLogger("annam.dynamo").setLevel(logging.WARNING)
logging.getLogger("annam.reconstruct").setLevel(logging.WARNING)
logging.getLogger("annam.model").setLevel(logging.WARNING)
logging.getLogger("annam.neighbor").setLevel(logging.WARNING)
log = logging.getLogger("annam.main")


def _split_key(device_key: str):
    """'228#WS/SSMet_0126/228' -> ('228', 'WS/SSMet_0126/228')."""
    if "#" in device_key:
        did, topic = device_key.split("#", 1)
        return did, topic
    return device_key, ""


def list_sensor_keys() -> list:
    """Scan WS_Spatial_Neighbors for every deviceId_topic key."""
    dynamo = boto3.resource("dynamodb", region_name=config.AWS_REGION)
    table = dynamo.Table(config.NEIGHBORS_TABLE)
    keys, kwargs = [], {"ProjectionExpression": config.NEIGHBORS_KEY_NAME}
    while True:
        resp = table.scan(**kwargs)
        for item in resp.get("Items", []):
            k = item.get(config.NEIGHBORS_KEY_NAME)
            if k:
                keys.append(k)
        lek = resp.get("LastEvaluatedKey")
        if not lek:
            break
        kwargs["ExclusiveStartKey"] = lek
    return keys


def reconstruct_one(device_key: str, dry_run: bool = False) -> dict:
    """Reconstruct a single sensor and write missing rows back to its table."""
    device_id, topic = _split_key(device_key)
    start_ts = config.START_DATE

    target_table = ddb.resolve_table_from_topic(topic)
    target_df = ddb.load_series(device_id, target_table, start_ts)
    if target_df.empty:
        return {"device": device_key, "status": "no_data"}

    # Load neighbors (precomputed relationships).
    neighbor_meta = ddb.get_neighbors(device_key)
    neighbor_frames = []
    for nb in neighbor_meta:
        nb_table = ddb.resolve_table_from_topic(nb["topic"])
        try:
            nb_df = ddb.load_series(nb["id"], nb_table, start_ts)
        except Exception as exc:
            # Neighbors are best-effort. A missing table or a transient read
            # error for ONE neighbor must not abort the whole target sensor —
            # it can still be reconstructed via interpolation + model.
            log.warning("Neighbor %s load failed (%s); skipping it.", nb["id"], exc)
            nb_df = None
        neighbor_frames.append({"id": nb["id"], "dist_km": nb["dist_km"], "df": nb_df})

    result = engine.run_reconstruction(target_df, neighbor_frames)
    records = result["insert_records"]

    if dry_run:
        return {"device": device_key, "status": "dry_run",
                "would_insert": len(records),
                "interval_min": result["interval_min"]}

    write_summary = ddb.write_reconstructed_rows(device_id, target_table, topic, records)
    return {"device": device_key, "status": "ok",
            "table": target_table,
            "interval_min": result["interval_min"],
            **write_summary}


def main():
    ap = argparse.ArgumentParser(description="Reconstruct Annam sensor gaps in place.")
    ap.add_argument("--limit", type=int, default=None,
                    help="Process only the first N sensors (smoke test).")
    ap.add_argument("--keys", nargs="*", default=None,
                    help="Explicit list of device keys; skips the neighbor scan.")
    ap.add_argument("--dry-run", action="store_true",
                    help="Reconstruct but do not write to DynamoDB.")
    ap.add_argument("--skip-preflight", action="store_true",
                    help="Skip environment validation (not recommended).")
    ap.add_argument("--strict-billing", action="store_true",
                    help="Treat a non-on-demand table as a hard error, not a warning.")
    args = ap.parse_args()

    # Validate the environment BEFORE doing any work. This turns silent failure
    # modes (wrong table routing, missing tables, throttle-prone billing) into a
    # loud, immediate abort. --skip-preflight bypasses it if you know better.
    if not args.skip_preflight:
        try:
            preflight.run_preflight(strict_billing=args.strict_billing)
        except preflight.PreflightError as exc:
            log.error("Preflight failed: %s", exc)
            raise SystemExit(2)

    started = time.time()
    keys = args.keys if args.keys else list_sensor_keys()
    if args.limit:
        keys = keys[: args.limit]

    log.info("Batch start: %d sensors (dry_run=%s)", len(keys), args.dry_run)

    ok = failed = no_data = total_inserted = 0
    for i, key in enumerate(keys, 1):
        t0 = time.time()
        try:
            res = reconstruct_one(key, dry_run=args.dry_run)
        except Exception as exc:  # one bad sensor must not kill the batch
            log.error("[%d/%d] %s FAILED: %s", i, len(keys), key, exc)
            res = {"device": key, "status": "error", "error": str(exc)}

        secs = round(time.time() - t0, 1)
        status = res["status"]
        ok += status == "ok"
        failed += status == "error"
        no_data += status == "no_data"
        total_inserted += res.get("inserted", 0)
        log.info("[%d/%d] %s -> %s inserted=%s (%.1fs)",
                 i, len(keys), key, status, res.get("inserted", res.get("would_insert", "-")), secs)

    elapsed = (time.time() - started) / 60
    log.info("Batch done in %.1f min: %d ok, %d no_data, %d failed; %d rows inserted total.",
             elapsed, ok, no_data, failed, total_inserted)

    # Flag the scheduled task as failed only if EVERY sensor failed — a few bad
    # sensors are normal and shouldn't trip alarms for the whole run.
    if keys and ok == 0 and not args.dry_run:
        raise SystemExit(1)


def lambda_handler(event, context):
    """Optional Lambda entrypoint. `event` may carry {"keys": [...], "limit": N,
    "dry_run": bool}. Returns a small summary."""
    keys = (event or {}).get("keys") or list_sensor_keys()
    limit = (event or {}).get("limit")
    dry = bool((event or {}).get("dry_run", False))
    if limit:
        keys = keys[:limit]
    results = []
    for key in keys:
        try:
            results.append(reconstruct_one(key, dry_run=dry))
        except Exception as exc:
            results.append({"device": key, "status": "error", "error": str(exc)})
    return {"processed": len(results),
            "inserted": sum(r.get("inserted", 0) for r in results),
            "ran_at": datetime.now(timezone.utc).isoformat()}


if __name__ == "__main__":
    main()
