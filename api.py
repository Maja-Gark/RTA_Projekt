# api.py
from fastapi import FastAPI
from pydantic import BaseModel
from typing import Optional
import joblib
import pandas as pd

from features import SmartHomeFeatureExtractor

app = FastAPI(title="Smart Home Anomaly Detector")
pipeline = joblib.load("anomaly_pipeline.pkl")

class DeviceStatus(BaseModel):
    event_id: str
    device_type: str
    room: Optional[str] = None
    brightness: Optional[float] = 0.0
    temperature: Optional[float] = 0.0
    door_status: Optional[str] = None
    status: Optional[str] = None
    working_time_min: Optional[int] = 0
    remaining_time_min: Optional[int] = 0
    timestamp: str

@app.post("/predict")
def predict_anomaly(data: DeviceStatus):
    df_input = pd.DataFrame([data.dict()])
    prediction = pipeline.predict(df_input)
    return {"is_anomaly": bool(prediction[0] == -1)}