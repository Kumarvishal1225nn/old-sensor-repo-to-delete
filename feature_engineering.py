"""
feature_engineering.py — Leakage-safe feature construction for reconstruction.

All features for a given timestamp are built from information that would have
been available BEFORE that timestamp (historical lags / rolling windows) or
from time-of-day calendar fields, never from the value being predicted or any
future original value. Lags and rolling stats are computed only over ORIGINAL
readings (imputation_method == "original"), so model-filled values never leak
back into the training signal.

Features produced per target column:
  Calendar : hour, day, weekday, month
  Cyclical : hour_sin, hour_cos, weekday_sin, weekday_cos
  Lags     : lag_1, lag_2, lag_3            (original-only)
  Rolling  : rolling_mean, rolling_std      (original-only, shifted by 1)
  Neighbor : aligned neighbor short-features for the same timestamp
"""

import numpy as np
import pandas as pd

import config


def _cyclical(values: np.ndarray, period: int):
    """Return (sin, cos) encoding of an integer cyclical field."""
    radians = 2.0 * np.pi * values / period
    return np.sin(radians), np.cos(radians)


def build_features(frame: pd.DataFrame, col: str, neighbor_ids: list) -> pd.DataFrame:
    """Build the leakage-safe feature matrix for predicting `col`.

    `frame` is the reindexed main frame (DatetimeIndex) and must contain an
    'imputation_method' column plus any attached neighbor short-feature columns.
    """
    idx = frame.index
    f = pd.DataFrame(index=idx)

    # ── calendar ──────────────────────────────────────────────────────────────
    hour = idx.hour.to_numpy()
    weekday = idx.dayofweek.to_numpy()
    f["hour"] = hour
    f["day"] = idx.day.to_numpy()
    f["weekday"] = weekday
    f["month"] = idx.month.to_numpy()

    # ── cyclical ───────────────────────────────────────────────────────────────
    f["hour_sin"], f["hour_cos"] = _cyclical(hour, 24)
    f["weekday_sin"], f["weekday_cos"] = _cyclical(weekday, 7)

    # ── lags + rolling stats over ORIGINAL values only (no leakage) ────────────
    orig = frame[col].where(frame["imputation_method"] == "original")
    f["lag_1"] = orig.shift(1)
    f["lag_2"] = orig.shift(2)
    f["lag_3"] = orig.shift(3)
    f["rolling_mean"] = orig.shift(1).rolling(6, min_periods=3).mean()
    f["rolling_std"] = orig.shift(1).rolling(6, min_periods=3).std()

    # ── aligned neighbor short-features for the same timestamp ─────────────────
    for nid in neighbor_ids:
        for short in ("Temp", "CorrTemp", "Hum", "CorrHum", "Pres", "Wind"):
            c = f"{short}_{nid}"
            if c in frame.columns:
                f[c] = frame[c]

    return f


def feature_columns_for(frame: pd.DataFrame, col: str, neighbor_ids: list) -> list:
    """Return just the ordered feature-column names (used by the iterative
    medium-gap filler which builds rows by position)."""
    return build_features(frame.iloc[:1], col, neighbor_ids).columns.tolist()
