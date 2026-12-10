"""Starts a throw-away Spark session with the hadoop-azure package so the jar lands in the image's Ivy cache."""
import os
from pyspark.sql import SparkSession
import cyberlife_common as cc

coord = os.environ.get("HADOOP_AZURE_COORD") or cc._hadoop_azure_coord()
spark = SparkSession.builder.master("local[1]").config("spark.jars.packages", coord).getOrCreate()
spark.range(1).count()
spark.stop()
print("prefetched", coord)
