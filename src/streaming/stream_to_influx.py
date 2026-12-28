"""
TV3 - Spark Structured Streaming:
Reads JSON telemetry from Kafka -> runs saved MLlib PipelineModels (KMeans + RandomForestClassifier)
-> writes enriched predictions to InfluxDB v2 (NoSQL Time-Series) per micro-batch.
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, LongType
from pyspark.ml import PipelineModel
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

SCHEMA = StructType(
    [
        StructField("test_set", StringType()),
        StructField("timestamp", StringType()),
        StructField("bearing", IntegerType()),
        StructField("rms", DoubleType()),
        StructField("kurtosis", DoubleType()),
        StructField("skewness", DoubleType()),
        StructField("variance", DoubleType()),
        StructField("peak2peak", DoubleType()),
        StructField("rms_sma5", DoubleType()),
        StructField("kurt_sma5", DoubleType()),
        StructField("sent_at_ms", LongType()),
    ]
)

FAULT_MAP = {0: "Healthy", 1: "Outer_Race_Fault", 2: "Inner_Race_Fault", 3: "Roller_Fault"}


def _load_dotenv_overrides():
    """Read non-empty key=value pairs from local .env (allows updating INFLUX_* without recreating containers)."""
    env_path = os.path.abspath(".env")
    if not os.path.isfile(env_path):
        return
    try:
        with open(env_path, "r", encoding="utf-8-sig") as f:
            for raw in f:
                line = raw.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip().strip('"').strip("'")
                if k and v:
                    os.environ[k] = v
    except OSError:
        pass


def write_batch_to_influx(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    _load_dotenv_overrides()
    influx_url = os.environ.get("INFLUX_URL", "http://localhost:8086")
    influx_org = os.environ.get("INFLUX_ORG", "uit-bigdata")
    influx_bucket = os.environ.get("INFLUX_BUCKET", "ims_bearing")
    influx_token = os.environ.get("INFLUX_TOKEN", "")

    rows = batch_df.collect()
    print(f"[Batch {batch_id}] Scored {len(rows)} records.")

    if not influx_token or influx_token.startswith("replace_"):
        # Safe dry-run mode when InfluxDB token isn't configured yet
        for r in rows[:3]:
            print(f"  DRY-RUN | {r['test_set']} B{r['bearing']} rms={r['rms']:.4f} cluster={r['cluster']} fault={FAULT_MAP.get(int(r['prediction']), 'Unknown')}")
        return

    with InfluxDBClient(url=influx_url, token=influx_token, org=influx_org) as client:
        write_api = client.write_api(write_options=SYNCHRONOUS)
        points = []
        for r in rows:
            p = (
                Point("bearing_telemetry")
                .tag("test_set", str(r["test_set"]))
                .tag("bearing", f"B{r['bearing']}")
                .tag("fault_type", FAULT_MAP.get(int(r["prediction"]), "Unknown"))
                .field("rms", float(r["rms"]))
                .field("kurtosis", float(r["kurtosis"]))
                .field("skewness", float(r["skewness"]))
                .field("variance", float(r["variance"]))
                .field("peak2peak", float(r["peak2peak"]))
                .field("cluster", int(r["cluster"]))
                .field("pred_code", int(r["prediction"]))
                # Without an explicit time, same-tag points in one write overwrite each other
                .time(int(r["sent_at_ms"]), WritePrecision.MS)
            )
            points.append(p)
        write_api.write(bucket=influx_bucket, org=influx_org, record=points)
    print(f"[Batch {batch_id}] Wrote {len(points)} points to InfluxDB bucket '{influx_bucket}'.")


def main():
    kafka_bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    kafka_topic = os.environ.get("KAFKA_TOPIC", "ims-bearing-telemetry")
    model_dir = os.path.abspath(os.environ.get("MODEL_DIR", "models/bearing_pipeline"))
    checkpoint_dir = os.path.abspath(os.environ.get("CHECKPOINT_DIR", "checkpoints/stream_influx"))

    spark = (
        SparkSession.builder.appName("IMS_Bearing_Streaming")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kmeans_model = PipelineModel.load(os.path.join(model_dir, "kmeans"))
    rf_model = PipelineModel.load(os.path.join(model_dir, "rf_classifier"))

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_stream.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("d"))
        .select("d.*")
        .dropna(subset=["rms", "kurtosis", "skewness", "variance", "peak2peak",
                        "rms_sma5", "kurt_sma5", "sent_at_ms"])
    )

    def process_batch(df, batch_id):
        if df.isEmpty():
            return
        k_out = kmeans_model.transform(df).drop("raw_features", "features")
        full_out = rf_model.transform(k_out).select(
            "test_set", "timestamp", "bearing", "rms", "kurtosis",
            "skewness", "variance", "peak2peak", "cluster", "prediction", "sent_at_ms",
        )
        write_batch_to_influx(full_out, batch_id)

    query = (
        parsed.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", checkpoint_dir)
        .trigger(processingTime="2 seconds")
        .start()
    )
    print(f"[Streaming] Listening on Kafka topic '{kafka_topic}' ({kafka_bootstrap})...")
    query.awaitTermination()


if __name__ == "__main__":
    main()
