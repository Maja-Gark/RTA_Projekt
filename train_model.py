# train_model.py
import json
import joblib
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.preprocessing import OneHotEncoder
from sklearn.ensemble import IsolationForest
from sklearn.pipeline import Pipeline

# IMPORT Z ZEWNĘTRZNEGO PLIKU
from features import SmartHomeFeatureExtractor

with open("historical_smart_home.json", "r", encoding="utf-8") as f:
    data = json.load(f)

df = pd.DataFrame(data)
categorical_features = ["device_type", "room", "status", "location", "door_status", "program"]

preprocessor = ColumnTransformer(
    transformers=[("cat", OneHotEncoder(handle_unknown="ignore", sparse_output=False), categorical_features)],
    remainder="passthrough"
)

pipeline = Pipeline([
    ("feature_extractor", SmartHomeFeatureExtractor()),
    ("encoder", preprocessor),
    ("model", IsolationForest(n_estimators=100, max_samples="auto", contamination=0.1, random_state=42))
])

print("Rozpoczynam trening potoku...")
pipeline.fit(df)

joblib.dump(pipeline, "anomaly_pipeline.pkl")
print("Sukces! Potok zapisany jako 'anomaly_pipeline.pkl'")