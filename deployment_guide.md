# Annam IoT Gap Reconstruction — Deployment Guide

This package detects and reconstructs missing timestamps in Annam weather-station
sensor data and writes the reconstructed rows **back into the same DynamoDB
table** they came from. There is **no S3 output, no separate output table, and
no CSV files** — the source table is the single source of truth.

One weekly **AWS Fargate** task reconstructs **all** ~143 sensors sequentially
in a single process; **EventBridge Scheduler** triggers it. No Step Functions,
no Lambda, no per-sensor fan-out — keeping the bill near zero and the moving
parts minimal for a sub-200-sensor, weekly workload.

```
EventBridge Scheduler (weekly cron)
        │  ecs:RunTask
        ▼
ECS Fargate — ONE task (main.py)
        ├─ list all sensor keys              (scan WS_Spatial_Neighbors)
        ├─ for each sensor (sequential loop):
        │     read target series + 3 neighbors        (DynamoDB Query)
        │     reconstruct  (interval → gaps → interpolate / model / neighbor)
        │     write ONLY missing rows back            ──► SAME DynamoDB table
        │           (insert-if-absent; originals never touched)
        └─ exit (non-zero only if EVERY sensor failed)
        │
        ▼
   CloudWatch Logs (14-day retention)  +  failure alarm
```

## Files

| File | Purpose |
|---|---|
| `config.py` | All editable settings (region, table routing, parameters). **Start here.** |
| `dynamodb_client.py` | DynamoDB reads, neighbor lookup, idempotent same-table write-back |
| `reconstruction_engine.py` | Core: interval detection, gap classification, 3-tier fill |
| `preflight.py` | Startup validation — fails loudly on missing/misrouted tables or throttle-prone billing |
| `feature_engineering.py` | Leakage-safe lag / rolling / calendar / cyclical features |
| `model_engine.py` | LightGBM primary, RandomForest fallback, model tournament |
| `neighbor_engine.py` | `merge_asof` neighbor alignment + long-gap blended reconstruction |
| `main.py` | **Entrypoint** — reconstructs ALL sensors in one task; also `lambda_handler` |
| `Dockerfile` | Container image for the Fargate task |
| `requirements.txt` | Python dependencies |
| `main.tf` | **All AWS infrastructure** (ECR, ECS, IAM, scheduler, log group, alarm) |
| `iam_task_policy.json` | Reference copy of the task-role policy (authoritative version is in `main.tf`) |

## How reconstruction works

1. **Interval detection** — the dominant sampling interval is the mode of
   positive consecutive timestamp gaps, rounded to whole minutes so drift
   (4m57s, 5m02s) collapses to the true interval (5 min).
2. **Missing-timestamp detection** — originals are rounded to the detected grid
   and reindexed onto the complete expected timeline. Missing slots come from
   the *time gaps*, never from pre-existing NaN rows.
3. **Three-tier fill** (per the spec):
   - gap ≤ 3 intervals → **linear (time) interpolation** (confidence High)
   - gap 4–12 intervals → **model reconstruction**, LightGBM primary with a
     TimeSeriesSplit tournament vs RandomForest/XGBoost (confidence Medium)
   - gap > 12 intervals → **neighbor-assisted reconstruction**, blending the
     top-3 precomputed neighbors weighted by reliability × (1/distance) ×
     coverage (confidence Low/Medium)
4. **Features are leakage-safe** — lags and rolling stats are computed only over
   *original* readings, so model-filled values never feed back into training.
5. **Neighbors at different intervals** are aligned with `pandas.merge_asof`
   (nearest match within one interval's tolerance), so a 10-min neighbor still
   populates a 5-min target.
6. **Write-back is idempotent.** Before inserting, the engine queries the table's
   existing sort keys and skips any timestamp that already exists. Each insert
   also carries a `attribute_not_exists(DeviceId)` condition as a final guard, so
   re-running the job inserts nothing new and never overwrites originals.
7. Every inserted row carries `IsReconstructed=true`, `ReconstructionMethod`,
   `ReconstructionTimestamp` (ISO-8601 UTC), and `ReconstructionConfidence`.

## Prerequisites

- The per-station data tables (`WS_*_Data`, `Awadh_IIT_Bombay_Data`) and
  `WS_Spatial_Neighbors` already exist, keyed `DeviceId` (PK) + `TimeStamp` (SK).
- Confirm they are **on-demand (PAY_PER_REQUEST)** — for a once-weekly burst,
  provisioned capacity sits idle ~99% of the week and costs far more:
  ```
  aws dynamodb describe-table --table-name WS_SSMet_0126_Data \
    --query 'Table.BillingModeSummary.BillingMode'
  ```
- Terraform ≥ 1.5, Docker, and AWS CLI configured.

## Step 1 — Configure

Edit `config.py`:
- `AWS_REGION` (default `ap-south-1`).
- `TOPIC_TO_TABLE` — verify every MQTT-topic prefix maps to the correct table.
- `DEFAULT_DATA_TABLE` — fallback when a topic matches no prefix.
- Optionally set `START_DATE` (env var) to bound history and cut batch time.

Edit `main.tf` `locals`:
- `region`, `account_id`
- `subnet_ids`, `security_groups`, `assign_public_ip`
- optional `alarm_sns_topic_arn`

> **Networking — the one thing people get wrong.** The task needs egress to the
> DynamoDB endpoint. Cheapest correct setup is a subnet with a **free VPC
> gateway endpoint for DynamoDB** (`assign_public_ip = false`). Alternatively a
> public subnet with `assign_public_ip = true` and a security group allowing
> outbound 443. **Do not add a NAT gateway** — it costs ~$32/month, dwarfing the
> rest of this bill.

## Step 2 — Provision infrastructure

```bash
terraform init
terraform apply
```

Note the `ecr_repository_url` output.

## Step 3 — Build and push the image

```bash
ECR_URL=$(terraform output -raw ecr_repository_url)
REGION=ap-south-1
aws ecr get-login-password --region $REGION \
  | docker login --username AWS --password-stdin "${ECR_URL%/*}"

# x86 (matches cpu_architecture = "X86_64" default):
docker build -t "$ECR_URL:latest" .
docker push "$ECR_URL:latest"

# ARM64 (if you set cpu_architecture = "ARM64" for ~20% savings):
# docker buildx build --platform linux/arm64 -t "$ECR_URL:latest" --push .
```

The task definition references `:latest`. Re-push then run; for production pin a
digest or version tag instead.

## Step 4 — Validate with one manual run

Every run starts with an automatic **preflight check** (`preflight.py`) that
verifies, before doing any work:
- every table in `TOPIC_TO_TABLE` + `DEFAULT_DATA_TABLE` actually exists in the
  configured region (catches wrong region / typo'd routing / missing table),
- each data table is keyed `DeviceId` (HASH) + `TimeStamp` (RANGE) — i.e. it's
  the table you think it is,
- `WS_Spatial_Neighbors` exists and is keyed `deviceId_topic`,
- tables are on-demand (PAY_PER_REQUEST) — a warning by default, a hard error
  with `--strict-billing`.

If anything is wrong it aborts with exit code 2 and a clear message, instead of
silently reading/writing the wrong table. To validate just the environment:

```bash
python preflight.py                  # standalone check, no reconstruction
```

Then smoke-test reconstruction. A **dry run** shows how many rows *would* be
inserted without writing anything:

```bash
python main.py --limit 5 --dry-run        # reconstruct first 5, write nothing
python main.py --keys "228#WS/SSMet_0126/228"   # real write for one sensor
python main.py --strict-billing           # refuse to run on provisioned tables
python main.py --skip-preflight           # bypass validation (not recommended)
```

Or run the whole batch on Fargate via the generated command:

```bash
terraform output -raw manual_run_command   # copy-paste & run
```

Tail logs:

```bash
aws logs tail /ecs/annam-recon --follow --region ap-south-1
```

Verify the inserts on one sensor:

```bash
aws dynamodb query --table-name WS_SSMet_0126_Data \
  --key-condition-expression "DeviceId = :d" \
  --filter-expression "IsReconstructed = :t" \
  --expression-attribute-values '{":d":{"S":"228"},":t":{"BOOL":true}}' \
  --region ap-south-1 --select COUNT
```

Run the same sensor a second time and confirm `inserted=0` in the logs — that
is the idempotency guarantee in action.

## Step 5 — Let the schedule run

`aws_scheduler_schedule.weekly` runs `main.py` every Monday 02:00 UTC. No further
action needed. Adjust `schedule_expression` in `main.tf` to change cadence.

## Operations

- **Logs**: `/ecs/annam-recon`, one summary line per sensor plus a final batch
  summary (`N ok, M no_data, K failed; T rows inserted total`).
- **Failure alarm**: `annam-recon-all-failed` fires only if *every* sensor failed
  in a run. For partial failures, grep the per-sensor `FAILED` lines.
- **Re-runs are always safe**: insert-if-absent means a re-run (manual or via the
  scheduler's retry policy) never duplicates or overwrites rows.

## Cost (order of magnitude, weekly)

- Fargate: one ~40-min task at 2 vCPU / 8 GB ≈ a few cents/run.
- DynamoDB on-demand: reads for ~143 sensors + writes of only the missing rows;
  pennies unless gaps are enormous.
- CloudWatch Logs: capped at 14-day retention.
- ECR: last 5 images only.

Total is typically **a few cents to low single-digit dollars per month**. The
single biggest avoidable cost would be a NAT gateway — use a DynamoDB gateway
endpoint or a public subnet instead.

## Tuning knobs (config.py)

- `ISO_MAX` / `MED_MAX` — gap-length tier boundaries (3 / 12 intervals).
- `CONT_VARS` / `RAIN_VARS` — which variables to reconstruct.
- `CLIP` / `JUMP` — physical clip ranges and continuity thresholds.
- `IMEI_PICK` — handle DeviceIds that interleave two physical units.
- `WRITE_BATCH_SIZE` — rows per write flush (DynamoDB caps batches at 25).
