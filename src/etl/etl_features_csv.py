"""
TV1 - Batch ETL with PySpark DataFrame, Window Functions & Spark SQL.
Reads IMS Bearing processed CSVs (test1, test2, test3), computes per-bearing
degradation features (SMA5, lag delta), runs Spark SQL summary, and writes Parquet.
"""

import os
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def main():
    data_dir = os.path.abspath(
        os.environ.get("DATA_DIR", "dataset/2_IMS_Bearing/processed_features")
    )
    parquet_dir = os.path.abspath(os.environ.get("PARQUET_DIR", "output/parquet"))

    spark = SparkSession.builder.appName("IMS_Bearing_ETL").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    sets = [
        ("set1", os.path.join(data_dir, "test1_features.csv")),
        ("set2", os.path.join(data_dir, "test2_features.csv")),
        ("set3", os.path.join(data_dir, "test3_features.csv")),
    ]

    dfs = []
    for set_name, path in sets:
        if not os.path.exists(path):
            print(f"[SKIP] Missing file: {path}")
            continue
        df = (
            spark.read.format("csv")
            .option("header", "true")
            .option("inferSchema", "true")
            .load(path)
            .withColumn("test_set", F.lit(set_name))
            .withColumn("ts", F.to_timestamp("timestamp"))
        )
        dfs.append(df)

    if not dfs:
        raise FileNotFoundError(f"No IMS feature CSVs found in {data_dir}")

    raw_df = dfs[0]
    for extra in dfs[1:]:
        raw_df = raw_df.unionByName(extra)

    # Aggregate 2-channel bearings (Set 1 has x/y channels per bearing) into 1 row per (test_set, ts, bearing)
    agg_df = (
        raw_df.dropna(subset=["ts", "rms", "kurtosis_pearson"])
        .filter(F.col("rms") > 0.01)  # drop final shutdown dead readings
        .groupBy("test_set", "ts", "bearing")
        .agg(
            F.avg("rms").alias("rms"),
            F.max("kurtosis_pearson").alias("kurtosis"),
            F.avg("skewness").alias("skewness"),
            F.avg("variance").alias("variance"),
            F.max("peak2peak").alias("peak2peak"),
        )
    )

    # Window Functions (matches OnTap_ThucHanh.pdf Bai 5)
    w = Window.partitionBy("test_set", "bearing").orderBy("ts")
    w_sma5 = w.rowsBetween(-4, Window.currentRow)

    feat_df = (
        agg_df.withColumn("rms_sma5", F.avg("rms").over(w_sma5))
        .withColumn("kurt_sma5", F.avg("kurtosis").over(w_sma5))
        .withColumn("rms_prev", F.lag("rms", 1).over(w))
        .withColumn("rms_delta", F.coalesce(F.col("rms") - F.col("rms_prev"), F.lit(0.0)))
        .withColumn("row_idx", F.row_number().over(w))
        .cache()
    )

    # Spark SQL CTE summary (matches OnTap_ThucHanh.pdf Bai 7)
    feat_df.createOrReplaceTempView("bearing_features")
    summary_df = spark.sql(
        """
        WITH stats AS (
            SELECT
                test_set,
                bearing,
                COUNT(*) AS snapshots,
                ROUND(MIN(rms), 4) AS min_rms,
                ROUND(MAX(rms), 4) AS max_rms,
                ROUND(MAX(kurtosis), 2) AS max_kurtosis
            FROM bearing_features
            GROUP BY test_set, bearing
        )
        SELECT * FROM stats ORDER BY test_set, bearing
        """
    )
    print("=== Summary (Spark SQL CTE) ===")
    summary_df.show(truncate=False)

    os.makedirs(parquet_dir, exist_ok=True)
    out_path = os.path.join(parquet_dir, "ims_features")
    feat_df.write.mode("overwrite").partitionBy("test_set").parquet(out_path)
    print(f"[OK] Saved clean Parquet features to: {out_path}")

    spark.stop()


if __name__ == "__main__":
    main()
