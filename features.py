# features.py
import pandas as pd
import numpy as np
from sklearn.base import BaseEstimator, TransformerMixin

class SmartHomeFeatureExtractor(BaseEstimator, TransformerMixin):
    def __init__(self):
        self.categorical_cols = ["device_type", "room", "status", "location", "door_status", "program"]
        self.columns_to_drop = ["timestamp", "event_id", "is_anomaly"]

    def fit(self, X, y=None):
        return self

    def transform(self, X):
        X_out = X.copy()
        if "timestamp" in X_out.columns:
            X_out["timestamp"] = pd.to_datetime(X_out["timestamp"])
            godzina = X_out["timestamp"].dt.hour
            X_out["sin_godzina"] = np.sin(2 * np.pi * godzina / 24)
            X_out["cos_godzina"] = np.cos(2 * np.pi * godzina / 24)

        X_out = X_out.drop(columns=[col for col in self.columns_to_drop if col in X_out.columns], errors="ignore")
        X_out = X_out.fillna(0)

        for col in self.categorical_cols:
            if col in X_out.columns:
                X_out[col] = X_out[col].astype(str)
        return X_out