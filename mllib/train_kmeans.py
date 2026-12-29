from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml import Pipeline

DATA_DIR = "/opt/spark/work-dir/dataset/processed_features"
OUT_PATH = "/opt/spark/work-dir/dataset/bearing_clusters.parquet"

def main():
    spark = SparkSession.builder.appName("IMS-Bearing-KMeans").getOrCreate()

    df = spark.read.option("header", "true").option("inferSchema", "true").csv(f"{DATA_DIR}/*.csv")
    print("Schema:", df.dtypes)

    # Ép kiểu sang double cho mọi cột trừ cột thời gian/tên (nếu có)
    ignore_cols = {"timestamp", "time", "date", "file", "filename", "bearing", "test"}
    feature_cols = []
    for col_name in df.columns:
        if col_name.lower() not in ignore_cols:
            df = df.withColumn(col_name, F.col(col_name).cast("double"))
            feature_cols.append(col_name)

    df_clean = df.na.drop(subset=feature_cols)
    print(f"After cleaning: {df_clean.count()} rows, feature columns: {feature_cols}")

    assembler = VectorAssembler(inputCols=feature_cols, outputCol="raw_features")
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=True)
    kmeans = KMeans(k=3, seed=42, featuresCol="features", predictionCol="health_cluster")

    pipeline = Pipeline(stages=[assembler, scaler, kmeans])
    model = pipeline.fit(df_clean)
    predictions = model.transform(df_clean)

    predictions.groupBy("health_cluster").count().orderBy("health_cluster").show()
    predictions.drop("raw_features", "features").write.mode("overwrite").parquet(OUT_PATH)
    print(f"Saved clustered data to {OUT_PATH}")

    spark.stop()

if __name__ == "__main__":
    main()