from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession
import os

conf = SparkConf().setAppName("master_job").setMaster("local[*]").set("spark.default.parallelism", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")
spark = SparkSession.builder.getOrCreate()

IPCOUNT_PATH = os.getenv("DEST_IPCOUNT_PATH", "s3://<your-bucket>/dest/ipcount")
SCORES_PATH = os.getenv("DEST_SCORES_PATH", "s3://<your-bucket>/dest/scores")
MASTER_OUT = os.getenv("MASTER_OUT_PATH", "s3://<your-bucket>/dest/master")

ipdf = spark.read.load(IPCOUNT_PATH)
scoresdf = spark.read.load(SCORES_PATH)

joindf = ipdf.join(scoresdf, ["username"], "inner")
joindf.write.mode("overwrite").save(MASTER_OUT)

sc.stop()
