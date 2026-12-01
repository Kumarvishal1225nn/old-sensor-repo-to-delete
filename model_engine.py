"""
model_engine.py — Per-device model training for medium-gap reconstruction.

Primary model : LightGBM (LGBMRegressor)
Fallback model: RandomForestRegressor (always available; no native libs needed)
Optional      : XGBoost, included in the tournament when installed.

For each target variable we run a small TimeSeriesSplit tournament and keep the
model with the lowest mean MAE, then refit it on all available original data.
Devices with too little history (< MIN_TRAIN_ROWS usable rows) are skipped for
modelling — their medium gaps fall back to interpolation upstream.
"""

import logging

import numpy as np
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import mean_absolute_error
from sklearn.model_selection import TimeSeriesSplit

log = logging.getLogger("recon.model")

MIN_TRAIN_ROWS = 100

# LightGBM is the primary model. Import defensively so the pipeline still runs
# (RandomForest fallback) on a host where the native lib is unavailable.
try:
    from lightgbm import LGBMRegressor
    _HAS_LGBM = True
except Exception as exc:  # pragma: no cover
    _HAS_LGBM = False
    log.warning("LightGBM unavailable (%s); using RandomForest fallback only.", exc)

try:
    from xgboost import XGBRegressor
    _HAS_XGB = True
except Exception:
    _HAS_XGB = False


def make_models() -> dict:
    """Return the candidate model set, primary first.

    LightGBM is the spec's primary model; RandomForest is the always-present
    fallback. XGBoost joins the tournament when installed.
    """
    models = {}
    if _HAS_LGBM:
        models["LightGBM"] = LGBMRegressor(
            n_estimators=200, max_depth=6, learning_rate=0.05,
            subsample=0.8, colsample_bytree=0.8, random_state=42, verbose=-1,
        )
    if _HAS_XGB:
        models["XGBoost"] = XGBRegressor(
            n_estimators=200, max_depth=5, learning_rate=0.05,
            subsample=0.8, colsample_bytree=0.8, random_state=42, verbosity=0,
        )
    # RandomForest is always present — guarantees a usable model even with no
    # gradient-boosting libs and on very sparse devices.
    models["RandomForest"] = RandomForestRegressor(
        n_estimators=200, max_depth=12, random_state=42, n_jobs=-1,
    )
    return models


def train_best_model(X, y):
    """Run the TimeSeriesSplit tournament and return (fitted_model, name, mae).

    Returns (None, None, None) if there is not enough data to train.
    """
    if len(X) < MIN_TRAIN_ROWS:
        return None, None, None

    n_splits = min(3, max(2, len(X) // 50))
    tscv = TimeSeriesSplit(n_splits=n_splits)

    best_name, best_mae, scores = None, np.inf, {}
    for name, model in make_models().items():
        maes = []
        try:
            for tr, te in tscv.split(X):
                model.fit(X.iloc[tr], y.iloc[tr])
                maes.append(mean_absolute_error(y.iloc[te], model.predict(X.iloc[te])))
        except Exception as exc:
            log.warning("Model %s failed during CV: %s", name, exc)
            continue
        if not maes:
            continue
        mean_mae = float(np.mean(maes))
        scores[name] = round(mean_mae, 4)
        if mean_mae < best_mae:
            best_mae, best_name = mean_mae, name

    if best_name is None:
        # Last-ditch fallback: fit RandomForest with no CV.
        rf = RandomForestRegressor(n_estimators=200, max_depth=12,
                                   random_state=42, n_jobs=-1)
        rf.fit(X, y)
        return rf, "RandomForest", None

    best_model = make_models()[best_name]
    best_model.fit(X, y)
    return best_model, best_name, scores
