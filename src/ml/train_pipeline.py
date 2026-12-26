"""
TV2 - Spark MLlib Pipeline (pyspark.ml):
  1. Unsupervised Anomaly Clustering: KMeans (k=3: Healthy / Warning / Critical) -> Silhouette score
  2. Supervised Fault Classification: RandomForestClassifier (labeled from NASA IMS Readme end-of-life modes)
Saves fitted PipelineModels to MODEL_DIR for reuse in Spark Structured Streaming.
"""

import os
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import ClusteringEvaluator, MulticlassClassificationEvaluator

FEATURE_COLS = ["rms", "kurtosis", "skewness", "variance", "peak2peak", "rms_sma5", "kurt_sma5"]


def main():
    parquet_path = os.path.abspath(
        os.path.join(os.environ.get("PARQUET_DIR", "output/parquet"), "ims_features")
    )
    model_dir = os.path.abspath(os.environ.get("MODEL_DIR", "models/bearing_pipeline"))

    spark = SparkSession.builder.appName("IMS_Bearing_MLlib").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet(parquet_path).dropna(subset=FEATURE_COLS).cache()
    print(f"[OK] Loaded {df.count()} feature rows from {parquet_path}")

    # Normalize progress ratio [0..1] per (test_set, bearing) to label NASA ground-truth fault phases
    w = Window.partitionBy("test_set", "bearing")
    labeled_df = (
        df.withColumn("max_idx", F.max("row_idx").over(w))
        .withColumn("progress", F.col("row_idx") / F.col("max_idx"))
        .withColumn(
            "label",
            F.when(F.col("progress") < 0.70, F.lit(0.0))  # Healthy
            .when(
                (F.col("progress") >= 0.85)
                & (
                    ((F.col("test_set") == "set2") & (F.col("bearing") == 1))
                    | ((F.col("test_set") == "set3") & (F.col("bearing") == 3))
                ),
                F.lit(1.0),  # Outer Race Fault
            )
            .when(
                (F.col("progress") >= 0.85)
                & (F.col("test_set") == "set1")
                & (F.col("bearing") == 3),
                F.lit(2.0),  # Inner Race Fault
            )
            .when(
                (F.col("progress") >= 0.85)
                & (F.col("test_set") == "set1")
                & (F.col("bearing") == 4),
                F.lit(3.0),  # Roller Element Defect
            )
            .otherwise(F.lit(None)),
        )
    )

    assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol="raw_features")
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=True)

    # --- Model 1: KMeans (matches Slide 86 of 2.2.CNPTDLL_Spark.pdf) ---
    kmeans = KMeans(k=3, seed=42, featuresCol="features", predictionCol="cluster")
    kmeans_pipeline = Pipeline(stages=[assembler, scaler, kmeans])
    kmeans_model = kmeans_pipeline.fit(df)
    k_preds = kmeans_model.transform(df)
    sil = ClusteringEvaluator(featuresCol="features", predictionCol="cluster").evaluate(k_preds)
    print(f"=== KMeans (k=3) Silhouette Score: {sil:.4f} ===")
    k_preds.groupBy("cluster").agg(
        F.count("*").alias("n"),
        F.round(F.avg("rms"), 4).alias("avg_rms"),
        F.round(F.avg("kurtosis"), 2).alias("avg_kurt"),
    ).orderBy("avg_rms").show()

    # --- Model 2: RandomForestClassifier (Fault Type Diagnosis) ---
    sup_df = labeled_df.filter(F.col("label").isNotNull())
    train_df, test_df = sup_df.randomSplit([0.8, 0.2], seed=42)

    rf = RandomForestClassifier(
        labelCol="label",
        featuresCol="features",
        numTrees=60,
        maxDepth=8,
        seed=42,
    )
    rf_pipeline = Pipeline(stages=[assembler, scaler, rf])
    rf_model = rf_pipeline.fit(train_df)
    preds = rf_model.transform(test_df)

    acc = MulticlassClassificationEvaluator(metricName="accuracy").evaluate(preds)
    f1 = MulticlassClassificationEvaluator(metricName="f1").evaluate(preds)
    print(f"=== RandomForestClassifier Accuracy: {acc:.4f} | F1: {f1:.4f} ===")
    preds.groupBy("label", "prediction").count().orderBy("label", "prediction").show()

    # Save both pipelines
    os.makedirs(model_dir, exist_ok=True)
    kmeans_model.write().overwrite().save(os.path.join(model_dir, "kmeans"))
    rf_model.write().overwrite().save(os.path.join(model_dir, "rf_classifier"))
    print(f"[OK] Saved models to: {model_dir}")

    spark.stop()


if __name__ == "__main__":
    main()
