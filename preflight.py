"""
preflight.py — Startup validation that converts SILENT failure modes into LOUD
ones before any reconstruction runs.

The dangerous failures in this pipeline don't throw — they produce wrong or
empty results: a topic prefix that resolves to the wrong table, a table that
doesn't exist (so reads return nothing), or a provisioned-capacity table that
will throttle a write burst. This module checks all of that up front and
aborts the batch with a clear message if anything is off.

Call run_preflight() at the start of main(); it raises PreflightError on any
hard problem and logs warnings for soft ones.
"""

import logging

import boto3
from botocore.exceptions import ClientError

import config

log = logging.getLogger("recon.preflight")


class PreflightError(RuntimeError):
    """Raised when the environment is misconfigured and the batch must not run."""


def _all_target_tables() -> set:
    """Every data table the pipeline could read from or write to."""
    tables = set(config.TOPIC_TO_TABLE.values())
    tables.add(config.DEFAULT_DATA_TABLE)
    return tables


def _describe(client, name: str):
    try:
        return client.describe_table(TableName=name)["Table"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ResourceNotFoundException":
            return None
        raise


def run_preflight(strict_billing: bool = False) -> dict:
    """Validate the AWS environment before the batch runs.

    Checks, per data table + the neighbor table:
      * the table EXISTS (catches wrong region / typo'd routing / missing table)
      * its key schema is DeviceId (HASH) + TimeStamp (RANGE) for data tables,
        and deviceId_topic (HASH) for the neighbor table (catches a table that
        exists but isn't the one we think it is)
      * billing mode is PAY_PER_REQUEST (on-demand). Provisioned tables risk
        throttling the weekly write burst — warned by default, hard-failed if
        strict_billing=True.

    Returns a summary dict. Raises PreflightError on any hard problem so the
    Fargate task exits non-zero immediately instead of silently doing wrong work.
    """
    client = boto3.client("dynamodb", region_name=config.AWS_REGION)
    errors, warnings = [], []

    log.info("Preflight: validating environment in region %s", config.AWS_REGION)

    # ── data tables ───────────────────────────────────────────────────────────
    data_tables = _all_target_tables()
    for name in sorted(data_tables):
        desc = _describe(client, name)
        if desc is None:
            errors.append(
                f"Data table '{name}' does NOT exist in region "
                f"{config.AWS_REGION}. Check TOPIC_TO_TABLE / DEFAULT_DATA_TABLE "
                f"in config.py and AWS_REGION."
            )
            continue

        # Key schema must be DeviceId (HASH) + TimeStamp (RANGE).
        schema = {k["KeyType"]: k["AttributeName"] for k in desc.get("KeySchema", [])}
        if schema.get("HASH") != config.DATA_PK or schema.get("RANGE") != config.DATA_SK:
            errors.append(
                f"Data table '{name}' has key schema {schema}, expected "
                f"HASH={config.DATA_PK} / RANGE={config.DATA_SK}. This is "
                f"probably not the table you intended."
            )

        # Billing mode.
        billing = (desc.get("BillingModeSummary", {}) or {}).get("BillingMode")
        # describe-table omits BillingModeSummary for some provisioned tables;
        # infer provisioned from a non-zero ProvisionedThroughput in that case.
        if billing is None:
            pt = desc.get("ProvisionedThroughput", {}) or {}
            rcu = pt.get("ReadCapacityUnits", 0)
            wcu = pt.get("WriteCapacityUnits", 0)
            billing = "PROVISIONED" if (rcu or wcu) else "PAY_PER_REQUEST"
        if billing != "PAY_PER_REQUEST":
            msg = (f"Data table '{name}' is {billing}, not PAY_PER_REQUEST. "
                   f"The weekly write burst may throttle; on-demand is "
                   f"cheaper and safer for this workload.")
            if strict_billing:
                errors.append(msg)
            else:
                warnings.append(msg)

    # ── neighbor table ────────────────────────────────────────────────────────
    nbr = _describe(client, config.NEIGHBORS_TABLE)
    if nbr is None:
        errors.append(
            f"Neighbor table '{config.NEIGHBORS_TABLE}' does NOT exist in "
            f"region {config.AWS_REGION}. The sensor list and neighbor lookup "
            f"both depend on it."
        )
    else:
        nschema = {k["KeyType"]: k["AttributeName"] for k in nbr.get("KeySchema", [])}
        if nschema.get("HASH") != config.NEIGHBORS_KEY_NAME:
            errors.append(
                f"Neighbor table '{config.NEIGHBORS_TABLE}' has HASH key "
                f"{nschema.get('HASH')}, expected {config.NEIGHBORS_KEY_NAME}."
            )

    # ── report ─────────────────────────────────────────────────────────────────
    for w in warnings:
        log.warning("Preflight warning: %s", w)

    if errors:
        for e in errors:
            log.error("Preflight error: %s", e)
        raise PreflightError(
            f"{len(errors)} preflight error(s) — aborting before any "
            f"reconstruction runs. Fix config.py / region and retry."
        )

    log.info("Preflight OK: %d data tables + neighbor table validated "
             "(%d warning(s)).", len(data_tables), len(warnings))
    return {"data_tables": sorted(data_tables),
            "neighbor_table": config.NEIGHBORS_TABLE,
            "warnings": warnings}


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    run_preflight()
