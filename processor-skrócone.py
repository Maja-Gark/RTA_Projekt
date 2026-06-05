# processor.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, BooleanType
from pyspark.sql.functions import concat_ws, col, lit, coalesce, when

input_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("room", StringType(), True),
    StructField("status", StringType(), True),
    StructField("brightness", DoubleType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("door_status", StringType(), True),
    StructField("open_duration_sec", IntegerType(), True),
    StructField("working_time_min", IntegerType(), True),
    StructField("burner_level", IntegerType(), True),
    StructField("location", StringType(), True),
    StructField("motion_detected", BooleanType(), True),
    StructField("volume", IntegerType(), True),
    StructField("watch_time_min", IntegerType(), True),
    StructField("target_temperature", IntegerType(), True),
    StructField("remaining_time_min", IntegerType(), True),
    StructField("program", StringType(), True),
    StructField("timestamp", StringType(), True)
])

output_schema = StructType(input_schema.fields + [
    StructField("is_anomaly", IntegerType(), True)
])

# JEDNA, POPRAWNA FUNKCJA MAPUJĄCA
def predict_anomalies_in_pandas(iterator):
    import joblib
    import numpy as np
    # Wymuszamy import wewnątrz izolowanego procesu workera Sparka
    from features import SmartHomeFeatureExtractor 
    
    pipeline = joblib.load('anomaly_pipeline.pkl')
    
    for pdf in iterator:
        predictions = pipeline.predict(pdf)
        pdf['is_anomaly'] = np.where(predictions == -1, 1, 0)
        
        for _, row in pdf.iterrows():
            if row['is_anomaly'] == 1:
                print(f"⚠️  [ALARM] Wykryto anomalię! Urządzenie: {row['device_type']} w pomieszczeniu: {row['room']}.")
            else:
                print(f"✅ [OK] {row['device_type']} ({row['room']}) działa prawidłowo.")
        yield pdf

# ============================================
# KROK 4: GŁÓWNY POTOK STRUMIENIOWY SPARK
# ============================================
spark = SparkSession.builder \
    .appName("SmartHomeAnomalyDetectorStreaming") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0-preview2") \
    .getOrCreate()

kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "broker:9092") \
    .option("subscribe", "smart_home") \
    .load()

parsed_stream = kafka_stream.select(
    from_json(col("value").cast("string"), input_schema).alias("data")
).select("data.*")

scored_stream = parsed_stream.mapInPandas(predict_anomalies_in_pandas, schema=output_schema)

payload_stream = scored_stream.select(
    col("timestamp"),
    col("device_type"),
    concat_ws(" | ", 
        when(col("temperature") > 0, concat_ws(": ", lit("Temp"), col("temperature"))),
        when(col("brightness") > 0, concat_ws(": ", lit("Bright"), col("brightness"))),
        when(col("status").isNotNull(), concat_ws(": ", lit("Status"), col("status"))),
        when(col("door_status").isNotNull(), concat_ws(": ", lit("Door"), col("door_status")))
    ).alias("details"),
    col("is_anomaly")
)

query = payload_stream.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .start()

# Uruchomienie zapisu na konsolę

query.awaitTermination()