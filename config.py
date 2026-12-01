"""
config.py — All editable settings for the Annam IoT gap-reconstruction pipeline.

This build writes reconstructed rows BACK INTO THE SAME DynamoDB table that the
original readings came from. There is no S3 output, no separate output table,
and no CSV files. The source table is the single source of truth.

Everything that depends on Annam's specific AWS setup lives here. Change values
in this file; you should not need to edit the logic modules.
"""

import os

# ──────────────────────────────────────────────────────────────────────────────
# AWS / region
# ──────────────────────────────────────────────────────────────────────────────
AWS_REGION = os.environ.get("AWS_REGION", "ap-south-1")

# ──────────────────────────────────────────────────────────────────────────────
# Table routing
#   A sensor's physical DynamoDB table is derived from its MQTT topic prefix
#   (e.g. "WS/SSMet_0126/228" -> WS_SSMet_0126_Data). Longest matching prefix
#   wins. This is both the READ source and the WRITE target — reconstructed
#   rows go back into the very same table.
# ──────────────────────────────────────────────────────────────────────────────
TOPIC_TO_TABLE = {
    "WS/SSMET_1225/":  "WS_SSMet_1225_Data",
    "WS/SSMet_1225/":  "WS_SSMet_1225_Data",
    "WS/SSMet_0126/":  "WS_SSMet_0126_Data",
    "WS/SSMet_0226/":  "WS_SSMet_0226_Data",
    "WS/Annam_0426/":  "WS_Annam_0426_Data",
    "WS/Annam_0526/":  "WS_Annam_0526_Data",
    "WS/Polytechnic/": "WS_Badbar_Polytechnic_Data",
    "WS/Campus/":      "WS_Campus_Data",
    "IIT/WS/IOT/":     "WS_IOT_Data",
    "WS/Mysuru/NIE/":  "WS_Mysuru_Data",
    "WS/SSMet/NARL/":  "WS_SSMet_NARL_Data",
    "WS/SSMet/KJSCE/": "WS_SSMet_KJSCE_Data",
    "IIT/WS/SSMet/":   "WS_SSMet_Data",
    "WS/SSMet/":       "WS_SSMet_Data",
    "WS/SVPU/":        "WS_SVPU_Data",
    "WS/KARGIL/":      "WS_KARGIL_Data",
    "WS/Vanix/":       "WS_Vanix_Data",
}

# Fallback table when a topic matches no prefix above.
DEFAULT_DATA_TABLE = os.environ.get("DEFAULT_DATA_TABLE", "WS_SSMet_Data")

# Every supported table (used only for validation / documentation).
ALL_TABLES = [
    "WS_SSMet_1225_Data", "WS_SSMet_0126_Data", "WS_SSMet_0226_Data",
    "WS_Annam_0426_Data", "WS_Annam_0526_Data", "WS_Badbar_Polytechnic_Data",
    "WS_Campus_Data", "WS_IOT_Data", "WS_Mysuru_Data", "WS_SSMet_NARL_Data",
    "WS_SSMet_KJSCE_Data", "WS_SSMet_Data", "WS_SVPU_Data", "WS_KARGIL_Data",
    "WS_Vanix_Data", "Awadh_IIT_Bombay_Data",
]

# ──────────────────────────────────────────────────────────────────────────────
# Neighbor table — relationships are PRECOMPUTED. We never compute distances.
# ──────────────────────────────────────────────────────────────────────────────
NEIGHBORS_TABLE = os.environ.get("NEIGHBORS_TABLE", "WS_Spatial_Neighbors")
NEIGHBORS_KEY_NAME = "deviceId_topic"   # partition key (e.g. "228#WS/SSMet_0126/228")
MAX_NEIGHBORS = 3

# ──────────────────────────────────────────────────────────────────────────────
# DynamoDB key / attribute names on the DATA tables
#   All WS_*_Data tables use DeviceId (PK) + TimeStamp (SK, string).
# ──────────────────────────────────────────────────────────────────────────────
DATA_PK = "DeviceId"
DATA_SK = "TimeStamp"
# Canonical string format the SK is stored in. Reconstructed rows are written
# with exactly this format so they sort correctly alongside originals.
TS_FORMAT = "%Y-%m-%d %H:%M:%S"

# Some DeviceIds interleave two physical units (different IMEINumber). Leave
# IMEI_PICK="most_temperature" to auto-pick the unit that actually reports
# CurrentTemperature most often; set IMEI_FILTER to pin one explicitly.
IMEI_ATTR = "IMEINumber"
IMEI_FILTER = os.environ.get("IMEI_FILTER")          # e.g. "868651069501360"
IMEI_PICK = os.environ.get("IMEI_PICK", "most_temperature")  # "most_temperature" | None

# ──────────────────────────────────────────────────────────────────────────────
# Reconstructed-row marker attributes (added to every inserted row)
# ──────────────────────────────────────────────────────────────────────────────
FLAG_IS_RECONSTRUCTED = "IsReconstructed"      # bool True
FLAG_METHOD = "ReconstructionMethod"           # "interpolation" | "model" | "neighbor"
FLAG_RECON_TS = "ReconstructionTimestamp"      # ISO-8601 UTC of when we wrote it
FLAG_CONFIDENCE = "ReconstructionConfidence"   # "High" | "Medium" | "Low"

# ──────────────────────────────────────────────────────────────────────────────
# Reconstruction parameters (faithful to the production notebook)
# ──────────────────────────────────────────────────────────────────────────────
DEFAULT_INTERVAL_MIN = 5

# Variables reconstructed (only those present in a given table are used).
CONT_VARS = ["CurrentTemperature", "CorrectedTemp", "CurrentHumidity",
             "CorrectedHumidity", "AtmPressure", "WindSpeed"]

RAIN_VARS = ["RainfallHourly", "RainfallDaily", "RainfallWeekly"]

# Static metadata columns. These are NEVER interpolated, modelled, or
# neighbor-filled. On a reconstructed row they are COPIED verbatim from the
# nearest valid original row (see dynamodb_client.write_reconstructed_rows).
# DeviceId / TimeStamp are the table keys and are handled separately, but are
# listed here so the metadata-copy logic can treat the whole set uniformly.
META_VARS = ["DeviceId", "TimeStamp", "IMEINumber", "Topic",
             "Latitude", "Longitude", "FirmwareVersion",
             "PcbVersion", "SDcardStatus"]

# Metadata columns copied onto reconstructed rows (excludes the keys, which are
# already set, and TimeStamp, which is the SK being created).
META_COPY_VARS = [c for c in META_VARS if c not in ("DeviceId", "TimeStamp")]

REF_COL = "CurrentTemperature"   # reference column for gap detection

# Physically plausible clip ranges.
CLIP = {"CurrentTemperature": (5, 55), "CorrectedTemp": (5, 55),
        "CurrentHumidity": (0, 100), "CorrectedHumidity": (0, 100),
        "AtmPressure": (940, 1060), "WindSpeed": (0, 60)}

# Max step-change thresholds for continuity correction.
JUMP = {"CurrentTemperature": 3, "CorrectedTemp": 3, "CurrentHumidity": 10,
        "CorrectedHumidity": 10, "AtmPressure": 1.5, "WindSpeed": 10}

# Neighbor feature short-names attached to the main frame.
NEIGHBOR_FEATURE_MAP = {
    "CurrentTemperature": "Temp", "CorrectedTemp": "CorrTemp",
    "CurrentHumidity": "Hum", "CorrectedHumidity": "CorrHum",
    "AtmPressure": "Pres", "WindSpeed": "Wind", "RainfallHourly": "RainH",
}

# Gap-size thresholds (in number of intervals), per the spec:
#   <= 3 intervals  -> linear interpolation
#   4 .. 12         -> model reconstruction (LightGBM primary)
#   > 12            -> neighbor-assisted reconstruction
ISO_MAX = 3
MED_MAX = 12

# Only reconstruct readings on/after this date (None = full history).
START_DATE = os.environ.get("START_DATE")  # e.g. "2026-01-01"

# Number of rows per DynamoDB BatchWriteItem flush (DynamoDB hard cap is 25).
WRITE_BATCH_SIZE = 25
