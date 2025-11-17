from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.functions import collect_list
import os

conf = SparkConf().setAppName("snow_job").setMaster("local[*]").set("spark.default.parallelism", "1")
sc = SparkContext(conf=conf)
sc.setLogLevel("ERROR")
spark = SparkSession.builder.getOrCreate()

# Snowflake connection options pulled from environment variables
SF_URL = os.getenv("SF_URL")  # e.g., xy12345.snowflakecomputing.com
SF_ACCOUNT = os.getenv("SF_ACCOUNT")  # account locator (without https)
SF_USER = os.getenv("SF_USER")
SF_PASSWORD = os.getenv("SF_PASSWORD")
SF_DATABASE = os.getenv("SF_DATABASE", "MY_DB")
SF_SCHEMA = os.getenv("SF_SCHEMA", "PUBLIC")
SF_ROLE = os.getenv("SF_ROLE", "ACCOUNTADMIN")
SF_WAREHOUSE = os.getenv("SF_WAREHOUSE", "COMPUTE_WH")

DEST_SCORES_PATH = os.getenv("DEST_SCORES_PATH", "s3://<your-bucket>/dest/scores")

if not all([SF_URL, SF_ACCOUNT, SF_USER, SF_PASSWORD]):
    raise RuntimeError("Snowflake credentials (SF_URL/SF_ACCOUNT/SF_USER/SF_PASSWORD) must be set in environment")

df = (
    spark.read.format("snowflake")
    .option("sfURL", SF_URL)
    .option("sfAccount", SF_ACCOUNT)
    .option("sfUser", SF_USER)
    .option("sfPassword", SF_PASSWORD)
    .option("sfDatabase", SF_DATABASE)
    .option("sfSchema", SF_SCHEMA)
    .option("sfRole", SF_ROLE)
    .option("sfWarehouse", SF_WAREHOUSE)
    .option("dbtable", os.getenv("SF_DB_TABLE", "scores"))
    .load()
)

aggdf = df.groupBy("username").agg(collect_list("score").alias("scores"))
aggdf.write.mode("overwrite").save(DEST_SCORES_PATH)

sc.stop()
