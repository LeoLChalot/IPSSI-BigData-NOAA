# Recalcule proprement la collection ghcn.resume (sous-ensemble réellement chargé).
import os
import time

from pyspark.sql import SparkSession, functions as F

HDFS = os.environ.get("HDFS_URI", "hdfs://namenode:8020")
MONGO = os.environ.get("MONGO_URI", "mongodb://mongo:27017")
MONGO_FMT = "com.mongodb.spark.sql.connector.MongoTableProvider"

spark = (SparkSession.builder.appName("fix-resume")
         .config("spark.hadoop.fs.defaultFS", HDFS)
         .config("spark.hadoop.dfs.replication", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

g = spark.read.parquet(f"{HDFS}/results/parquet/observations")
nb_obs = g.count()
nb_st = g.select("station").distinct().count()
nb_pays = g.select("country").distinct().count()
ymin = int(g.agg(F.min("year")).collect()[0][0])
ymax = int(g.agg(F.max("year")).collect()[0][0])

jvm = spark._jvm
fs = jvm.org.apache.hadoop.fs.FileSystem.get(
    jvm.java.net.URI.create(HDFS), spark._jsc.hadoopConfiguration())
raw_bytes = fs.getContentSummary(jvm.org.apache.hadoop.fs.Path("/raw")).getLength()

resume = spark.createDataFrame([{
    "nb_stations": nb_st,
    "nb_pays": nb_pays,
    "nb_observations": nb_obs,
    "annee_min": ymin,
    "annee_max": ymax,
    "taille_raw_octets": raw_bytes,
    "nb_fichiers_raw": 1787,
    "traite_le": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
}])
resume.write.format(MONGO_FMT).mode("overwrite") \
    .option("connection.uri", f"{MONGO}/ghcn.resume").save()
print("RESUME_OK", nb_st, nb_pays, nb_obs, ymin, ymax, raw_bytes, flush=True)
spark.stop()
