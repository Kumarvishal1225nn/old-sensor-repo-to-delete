# Dockerfile — Annam reconstruction worker (ONE task reconstructs ALL sensors).
#
# A single weekly Fargate task runs main.py, which loops over every sensor in
# one process. The image pull and the heavy library imports (lightgbm /
# xgboost) are therefore paid ONCE per run instead of ~143 times.
#
# ARCHITECTURE NOTE: this image builds for whatever architecture you build on.
# The Terraform task definition pins cpu_architecture = "X86_64" by default,
# matching a plain `docker build` on an x86 machine. To use ARM64 (cheaper),
# build with:  docker buildx build --platform linux/arm64 -t <repo>:latest --push .
# and set cpu_architecture = "ARM64" in main.tf. A mismatch causes the task to
# fail to start with "exec format error".

FROM python:3.11-slim

# libgomp1 is required by lightgbm / xgboost at runtime.
RUN apt-get update && apt-get install -y --no-install-recommends \
        libgomp1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install deps first so the layer caches when only source changes.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Application code.
COPY config.py dynamodb_client.py feature_engineering.py model_engine.py \
     neighbor_engine.py reconstruction_engine.py preflight.py main.py ./

# The scheduled Fargate task runs the whole batch in one process.
ENTRYPOINT ["python", "main.py"]
