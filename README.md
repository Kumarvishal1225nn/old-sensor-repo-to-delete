# IoT Sensor Gap Reconstruction on AWS

A production pipeline that **detects and reconstructs missing timestamps** in weather-station IoT data across **~143 sensors**, writing the recovered readings back into DynamoDB. It was built during my data engineering internship at **Annam AI**.

![Python](https://img.shields.io/badge/Python-3.11-blue) ![AWS](https://img.shields.io/badge/AWS-Fargate%20%7C%20DynamoDB%20%7C%20EventBridge-orange) ![Terraform](https://img.shields.io/badge/IaC-Terraform-7B42BC) ![ML](https://img.shields.io/badge/ML-LightGBM%20%7C%20RandomForest%20%7C%20XGBoost-green)

---

## The problem

Field weather stations drop readings all the time: network outages, power loss, firmware drift. Those gaps break downstream analytics and forecasting. This pipeline finds every missing slot in each sensor's timeline and fills it with the best available method. Each filled value gets a confidence label, and original readings are never touched.

## Architecture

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

**Design choice:** a single weekly Fargate task handles every sensor in sequence, with no Step Functions, Lambda fan-out or extra output tables. For a workload under 200 sensors run once a week, this keeps cost near zero and leaves few parts that can break. Container start-up and heavy library imports happen once per run, not 143 times.

## How reconstruction works

1. **Interval detection:** the sampling interval is the mode of the gaps between consecutive timestamps, rounded to whole minutes, so clock drift (4m57s, 5m02s) still resolves to the true 5-minute interval.
2. **Missing-timestamp detection:** readings are snapped to the detected grid and laid over the complete expected timeline. Gaps are found from missing time slots, not from NaN rows that already exist.
3. **Three-tier fill**, chosen by gap length:

| Gap length | Method | Confidence |
|---|---|---|
| ≤ 3 intervals | Time-based linear interpolation | High |
| 4–12 intervals | ML model per variable: **LightGBM**, picked in a `TimeSeriesSplit` comparison against RandomForest and XGBoost | Medium |
| > 12 intervals | **Neighbor-assisted** fill that blends the top 3 nearby stations, weighted by reliability × 1/distance × coverage, and pins the result to the target's known values on each side of the gap | Low |

4. **Post-processing:** rainfall gaps are zero-filled, and a continuity correction smooths the joins at gap edges.

### Engineering highlights
- **Idempotent write-back:** uses insert-if-absent writes, so re-running the job never duplicates or overwrites data.
- **Leakage-safe features:** lag, rolling, calendar and cyclical features are built only from past data.
- **Mixed sampling rates:** `pandas.merge_asof` aligns neighbor stations that sample at different intervals (for example 5-min vs 10-min).
- **Fault isolation:** a failure in one sensor is logged and the run continues. The job exits non-zero only if every sensor fails.
- **Preflight checks:** the job stops loudly at start-up if a table is missing or misrouted, or if the billing mode is likely to throttle.
- **Infrastructure as code:** Terraform defines ECR, ECS, IAM (least privilege), the scheduler, log groups and alarms.

## Project structure

| File | Purpose |
|---|---|
| `main.py` | Entrypoint; reconstructs all sensors in one run |
| `config.py` | All editable settings (region, table routing, thresholds) |
| `reconstruction_engine.py` | Core logic: interval detection, gap classification, three-tier fill |
| `model_engine.py` | LightGBM / RandomForest / XGBoost model comparison |
| `neighbor_engine.py` | Neighbor alignment and long-gap blended reconstruction |
| `feature_engineering.py` | Leakage-safe time-series features |
| `dynamodb_client.py` | DynamoDB reads, neighbor lookup, idempotent write-back |
| `preflight.py` | Start-up validation |
| `main.tf` | All AWS infrastructure (Terraform) |
| `iam_task_policy.json` | Reference task-role policy |
| `Dockerfile` | Container image for the Fargate task |
| `deployment_guide.md` | Step-by-step deployment instructions |

## Usage

```bash
pip install -r requirements.txt

python main.py                 # process every sensor
python main.py --limit 5       # smoke test on the first 5 sensors
python main.py --dry-run       # reconstruct without writing to DynamoDB
```

Full AWS deployment (ECR push, `terraform apply`, scheduling) is covered in [`deployment_guide.md`](deployment_guide.md).

## Tech stack

**Python** · pandas · NumPy · scikit-learn · LightGBM · XGBoost · boto3 · **AWS** ECS Fargate · EventBridge Scheduler · DynamoDB · ECR · IAM · CloudWatch · **Terraform** · Docker

---

**Kumar Vishal** · MS Data Science, IIT Ropar × IIM Amritsar · [LinkedIn](https://www.linkedin.com/in/kumar-vishal-73aa69236/) · [Portfolio](https://www.datascienceportfol.io/Dataenthusiast)
