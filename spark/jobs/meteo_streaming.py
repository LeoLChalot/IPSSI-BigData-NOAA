# =============================================================================
# meteo_streaming.py — Spark Structured Streaming
#   Kafka topic `meteo-live` (producteur Open-Meteo)
#     -> persistance brute du flux en JSON dans HDFS /streaming/meteo-live
#     -> état courant par ville        -> MongoDB meteo.live_ville
#     -> fenêtres glissantes 10 min    -> MongoDB meteo.live_window
#                                              + HDFS /streaming/meteo-live-window
# =============================================================================
import os

from pyspark.sql import SparkSession, functions as F, types as T

HDFS = os.environ.get("HDFS_URI", "hdfs://namenode:8020")
MONGO = os.environ.get("MONGO_URI", "mongodb://mongo:27017")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.environ.get("TOPIC", "meteo-live")

spark = (SparkSession.builder
         .appName("meteo-streaming")
         .config("spark.hadoop.fs.defaultFS", HDFS)
         .config("spark.hadoop.dfs.replication", "2")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")


def log(*a):
    print("[meteo-streaming]", *a, flush=True)


schema = T.StructType([
    T.StructField("ville", T.StringType()),
    T.StructField("pays", T.StringType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("ts", T.StringType()),
    T.StructField("temperature", T.DoubleType()),
    T.StructField("temperature_ressentie", T.DoubleType()),
    T.StructField("humidity", T.DoubleType()),
    T.StructField("precipitation", T.DoubleType()),
    T.StructField("weather_code", T.IntegerType()),
    T.StructField("meteo", T.StringType()),
    T.StructField("windspeed", T.DoubleType()),
    T.StructField("winddirection", T.DoubleType()),
    T.StructField("pressure", T.DoubleType()),
    T.StructField("cloudcover", T.DoubleType()),
    T.StructField("ingest_ts", T.StringType()),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", "2000")
       .option("failOnDataLoss", "false")
       .load())

parsed = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("j"),
                    F.col("timestamp").alias("kafka_ts"))
          .select("j.*", "kafka_ts")
          .withColumn("event_time", F.to_timestamp("ts"))
          .withColumn("ingest_time", F.to_timestamp("ingest_ts"))
          .where(F.col("ville").isNotNull() & F.col("event_time").isNotNull()))

log(f"stream Kafka connecté: {KAFKA} topic={TOPIC}")

# ---- 1. flux brut -> HDFS (JSON) -------------------------------------------
q_raw = (parsed.writeStream
         .outputMode("append").format("json")
         .option("path", f"{HDFS}/streaming/meteo-live")
         .option("checkpointLocation", f"{HDFS}/checkpoints/meteo-live-raw")
         .trigger(processingTime="30 seconds")
         .start())

# ---- 2. dernier état connu par ville -> Mongo meteo.live_ville --------------
def upsert_live(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    (batch_df.write.format("com.mongodb.spark.sql.connector.MongoTableProvider").mode("append")
     .option("connection.uri", f"{MONGO}/meteo.live_ville")
     .save())


last_ville = (parsed.withWatermark("event_time", "10 minutes")
              .groupBy("ville")
              .agg(F.last("temperature", ignorenulls=True).alias("temperature"),
                   F.last("meteo", ignorenulls=True).alias("meteo"),
                   F.last("weather_code", ignorenulls=True).alias("weather_code"),
                   F.last("humidity", ignorenulls=True).alias("humidity"),
                   F.last("windspeed", ignorenulls=True).alias("windspeed"),
                   F.last("precipitation", ignorenulls=True).alias("precipitation"),
                   F.last("pressure", ignorenulls=True).alias("pressure"),
                   F.last("cloudcover", ignorenulls=True).alias("cloudcover"),
                   F.last("ts", ignorenulls=True).alias("ts"),
                   F.first("pays", ignorenulls=True).alias("pays"),
                   F.first("lat", ignorenulls=True).alias("lat"),
                   F.first("lon", ignorenulls=True).alias("lon"),
                   F.max("ingest_time").alias("ingest_time")))
q_last = (last_ville.writeStream.outputMode("update")
          .foreachBatch(upsert_live)
          .option("checkpointLocation", f"{HDFS}/checkpoints/meteo-live-last")
          .trigger(processingTime="30 seconds")
          .start())

# ---- 3. fenêtres glissantes 10 min par ville -> Mongo + HDFS ----------------
def write_win(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    (batch_df.write.format("com.mongodb.spark.sql.connector.MongoTableProvider").mode("append")
     .option("connection.uri", f"{MONGO}/meteo.live_window")
     .save())
    (batch_df.withColumn("batch_id", F.lit(batch_id)).write.mode("append")
     .json(f"{HDFS}/streaming/meteo-live-window"))


win = (parsed.withWatermark("event_time", "15 minutes")
       .groupBy(F.window("event_time", "10 minutes"), "ville", "pays", "lat", "lon")
       .agg(F.avg("temperature").alias("temp_moy"),
            F.min("temperature").alias("temp_min"),
            F.max("temperature").alias("temp_max"),
            F.avg("humidity").alias("humidite_moy"),
            F.sum("precipitation").alias("precip_cumul"),
            F.avg("windspeed").alias("vent_moy"),
            F.avg("pressure").alias("pression_moy"),
            F.count("*").alias("nb_obs"))
       .select("ville", "pays", "lat", "lon",
               F.col("window.start").alias("fenetre_debut"),
               F.col("window.end").alias("fenetre_fin"),
               "temp_moy", "temp_min", "temp_max", "humidite_moy",
               "precip_cumul", "vent_moy", "pression_moy", "nb_obs"))
q_win = (win.writeStream.outputMode("update")
         .foreachBatch(write_win)
         .option("checkpointLocation", f"{HDFS}/checkpoints/meteo-live-win")
         .trigger(processingTime="30 seconds")
         .start())

log("3 streams actifs (HDFS raw / live_ville / live_window) — awaitTermination")
spark.streams.awaitAnyTermination()
