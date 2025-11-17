from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.functions import count
import os

conf = SparkConf().setAppName("s3_job").setMaster("local[*]").set("spark.default.parallelism", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")
spark = SparkSession.builder.getOrCreate()

SRC_PATH = os.getenv("SRC_S3_PATH", "s3://<your-bucket>/src/")
DEST_IPCOUNT_PATH = os.getenv("DEST_IPCOUNT_PATH", "s3://<your-bucket>/dest/ipcount")

# Read raw data from S3 (parquet/json/csv supported depending on how data was written)
df = spark.read.load(SRC_PATH)

# basic aggregation
aggdf = df.groupBy("username").agg(count("ip").alias("ipcount"))

# write output
aggdf.write.mode("overwrite").save(DEST_IPCOUNT_PATH)

sc.stop()
