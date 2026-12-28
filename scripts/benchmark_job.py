"""Job đo hiệu năng: đọc raw 20 kHz (hoặc CSV đặc trưng) -> groupBy -> window -> 2 action."""
import argparse
import os
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

p = argparse.ArgumentParser()
p.add_argument("--input", required=True)
p.add_argument("--raw", action="store_true")
p.add_argument("--cache", action="store_true")
p.add_argument("--label", required=True)
p.add_argument("--hold", type=int, default=0, help="giữ Spark UI :4040 thêm N giây để chụp")
a = p.parse_args()

spark = SparkSession.builder.appName("bench-" + a.label).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
start = time.time()

if a.raw:
    schema = "c1 double, c2 double, c3 double, c4 double"      # Set 2/3: 4 kênh
    df = (spark.read.csv(a.input, sep="\t", schema=schema)
          .withColumn("file", F.input_file_name()))
    aggs = []
    for c in ("c1", "c2", "c3", "c4"):
        aggs += [F.sqrt(F.avg(F.col(c) * F.col(c))).alias(c + "_rms"),
                 F.kurtosis(c).alias(c + "_kurt"), F.skewness(c).alias(c + "_skew"),
                 (F.max(c) - F.min(c)).alias(c + "_p2p")]
    feat = df.groupBy("file").agg(*aggs)
    key, value, order = F.lit(1), "c1_rms", "file"
else:
    df = spark.read.csv(a.input, header=True, inferSchema=True).withColumn("file", F.input_file_name())
    feat = df.groupBy("file", "bearing", "timestamp").agg(F.avg("rms").alias("rms"))
    key, value, order = F.concat_ws("|", "file", "bearing"), "rms", "timestamp"

window = Window.partitionBy("k").orderBy(order).rowsBetween(-4, 0)
result = feat.withColumn("k", key).withColumn("sma5", F.avg(value).over(window))
if a.cache:
    result = result.cache()

rows = result.count()                                   # action 1
result.agg(F.max("sma5"), F.avg(value)).collect()       # action 2: dùng lại nếu đã cache
elapsed = time.time() - start
print("BENCH,%s,%d,%.2f" % (a.label, rows, elapsed), flush=True)
time.sleep(a.hold)
spark.stop()
