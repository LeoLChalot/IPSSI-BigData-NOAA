# =============================================================================
# ghcn_batch.py — Job Spark BATCH
#   HDFS /raw/dly/*.dly (fichiers bruts NOAA GHCN, format fixe 269 car.)
#     -> parsing Spark (colonnes à largeur fixe + explode des 31 jours)
#     -> couche "gold" Parquet partitionnée dans HDFS /results/parquet
#     -> agrégations (tendances climatiques, records, extrêmes, précipitations)
#     -> CSV dans HDFS /results/csv  +  collections MongoDB ghcn.*
# =============================================================================
import os
import time

from pyspark.sql import SparkSession, functions as F

HDFS = os.environ.get("HDFS_URI", "hdfs://namenode:8020")
MONGO = os.environ.get("MONGO_URI", "mongodb://mongo:27017")

spark = (SparkSession.builder
         .appName("ghcn-batch")
         .config("spark.hadoop.fs.defaultFS", HDFS)
         .config("spark.hadoop.dfs.replication", "2")
         .config("spark.sql.shuffle.partitions", "32")
         .config("spark.sql.adaptive.enabled", "true")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")


def log(*a):
    print("[ghcn-batch]", *a, flush=True)


ELEMENTS = ("TMAX", "TMIN", "PRCP", "SNOW", "TAVG")

# ---------------------------------------------------------------- 1. lecture
t0 = time.time()
raw = spark.read.text(f"{HDFS}/raw/dly/*.dly")
n_files = len(raw.inputFiles())
log(f"lecture de {n_files} fichiers bruts .dly dans HDFS")

# ------------------------------------------------- 2. parsing format fixe
# .dly : ID(11) YEAR(4) MONTH(2) ELEMENT(4) puis 31 blocs de 8 car.
#        bloc jour d : VALUE(5) MFLAG(1) QFLAG(1) SFLAG(1) -> col. 22+(d-1)*8
parsed = (raw.select(F.col("value").alias("line"))
          .withColumn("station", F.substring("line", 1, 11))
          .withColumn("year", F.substring("line", 12, 4).cast("int"))
          .withColumn("month", F.substring("line", 16, 2).cast("int"))
          .withColumn("element", F.substring("line", 18, 4))
          .where(F.col("element").isin(*ELEMENTS)))

days_expr = F.expr(
    "transform(sequence(1,31), d -> struct("
    "  d AS day,"
    "  cast(substr(line, 22 + (d-1)*8, 5) AS int) AS v,"
    "  substr(line, 27 + (d-1)*8, 1) AS mflag,"
    "  substr(line, 28 + (d-1)*8, 1) AS qflag"
    ")) AS drecs")

obs = (parsed.withColumn("drecs", days_expr)
       .select("station", "year", "month", "element", "drecs")
       .withColumn("d", F.explode("drecs"))
       .where(F.col("d.v") != -9999)                      # -9999 = manquant
       .withColumn("date", F.make_date("year", "month", F.col("d.day")))
       .where(F.col("date").isNotNull())                  # 31 fév. etc. -> null
       .withColumn("value",
                   F.when(F.col("element").isin("TMAX", "TMIN", "TAVG"),
                          F.col("d.v") / 10.0)           # dixièmes de °C -> °C
                   .when(F.col("element") == "PRCP", F.col("d.v") / 10.0)  # mm
                   .otherwise(F.col("d.v").cast("double")))                 # SNOW en mm
       .select("station", "date", "element", "value"))

# ------------------------------------------------------- 3. référentiel stations
st = (spark.read.text(f"{HDFS}/raw/meta/ghcnd-stations.txt")
      .select(F.col("value").alias("l"))
      .withColumn("station", F.substring("l", 1, 11))
      .withColumn("lat", F.substring("l", 13, 8).cast("double"))
      .withColumn("lon", F.substring("l", 22, 9).cast("double"))
      .withColumn("elev", F.substring("l", 32, 6).cast("double"))
      .withColumn("state", F.substring("l", 39, 2))
      .withColumn("country", F.substring("l", 1, 2))   # préfixe FIPS de l'ID = pays
      .withColumn("name", F.trim(F.substring("l", 44, 30)))
      .select("station", "lat", "lon", "elev", "state", "country", "name"))

countries = (spark.read.text(f"{HDFS}/raw/meta/ghcnd-countries.txt")
             .select(F.col("value").alias("l"))
             .withColumn("code", F.substring("l", 1, 2))
             .withColumn("country_name", F.trim(F.substring("l", 4, 200)))
             .select("code", "country_name"))

# ------------------------------------------------- 4. couche gold (Parquet)
gold = (obs.join(st, "station")
        .withColumn("year", F.year("date"))
        .withColumn("month", F.month("date")))
gold.write.mode("overwrite").partitionBy("element", "year") \
    .parquet(f"{HDFS}/results/parquet/observations")
log(f"gold Parquet écrit dans {HDFS}/results/parquet/observations "
    f"({time.time()-t0:.0f}s)")

g = spark.read.parquet(f"{HDFS}/results/parquet/observations")
nb_obs = g.count()
log(f"observations journalières: {nb_obs:,}")


def save(df, name, mongo=True):
    n = df.count()
    log(f"-> {name}: {n:,} lignes")
    df.coalesce(1).write.mode("overwrite").option("header", "true") \
        .csv(f"{HDFS}/results/csv/{name}")
    if mongo:
        (df.write.format("com.mongodb.spark.sql.connector.MongoTableProvider").mode("overwrite")
         .option("connection.uri", f"{MONGO}/ghcn.{name}")
         .save())


# ------------------------------------------------------ 5. agrégats annuels
tmax = (g.where("element='TMAX'")
        .groupBy("station", "country", "name", "lat", "lon", "year")
        .agg(F.avg("value").alias("tmax_moy"), F.count("*").alias("nb_jours")))
tmin = (g.where("element='TMIN'")
        .groupBy("station", "year")
        .agg(F.avg("value").alias("tmin_moy")))
prcp = (g.where("element='PRCP'")
        .groupBy("station", "year")
        .agg(F.sum("value").alias("prcp_cum")))
ann = tmax.join(tmin, ["station", "year"]).join(prcp, ["station", "year"], "left")

# température annuelle par pays
save(ann.groupBy("country", "year")
     .agg(F.avg("tmax_moy").alias("tmax_moy"),
          F.avg("tmin_moy").alias("tmin_moy"),
          F.avg("prcp_cum").alias("prcp_moy_mm"),
          F.countDistinct("station").alias("nb_stations"),
          F.sum("nb_jours").alias("nb_observations"))
     .orderBy("country", "year"),
     "temp_annuelle_pays")

# précipitations annuelles par pays (alias dédié pour le dashboard)
save(ann.groupBy("country", "year")
     .agg(F.avg("prcp_cum").alias("prcp_moy_mm"),
          F.countDistinct("station").alias("nb_stations"))
     .orderBy("country", "year"),
     "precip_annuelle_pays")

# ------------------------------------------------------------- 6. records
rec_tmax = (g.where("element='TMAX'").groupBy("station")
            .agg(F.max(F.struct(F.col("value").alias("v"), F.col("date").alias("d"))).alias("mx")))
rec_tmin = (g.where("element='TMIN'").groupBy("station")
            .agg(F.min(F.struct(F.col("value").alias("v"), F.col("date").alias("d"))).alias("mn")))
records = (rec_tmax.join(rec_tmin, "station").join(st, "station")
           .select("station", "country", "name", "lat", "lon",
                   F.col("mx.v").alias("tmax_record"),
                   F.col("mx.d").alias("date_tmax_record"),
                   F.col("mn.v").alias("tmin_record"),
                   F.col("mn.d").alias("date_tmin_record")))
save(records, "records_station")

# ------------------------------------------------- 7. tendances (régression)
reg = (ann.groupBy("station", "country", "name", "lat", "lon")
       .agg(F.count("*").alias("nb_annees"),
            F.min("year").alias("annee_min"),
            F.max("year").alias("annee_max"),
            F.avg("year").alias("xbar"),
            F.avg(F.col("year") * F.col("tmax_moy")).alias("xy_tmax"),
            F.avg(F.col("year") * F.col("tmin_moy")).alias("xy_tmin"),
            F.avg(F.col("year") ** 2).alias("x2bar"),
            F.avg("tmax_moy").alias("tmax_moy_station"),
            F.avg("tmin_moy").alias("tmin_moy_station")))
pente = (F.col("xy_tmax") - F.col("xbar") * F.col("tmax_moy_station")) / \
        (F.col("x2bar") - F.col("xbar") ** 2)
pente_min = (F.col("xy_tmin") - F.col("xbar") * F.col("tmin_moy_station")) / \
            (F.col("x2bar") - F.col("xbar") ** 2)
tendance_station = reg.withColumn(
    "pente_tmax_decennie", (pente * 10).cast("double")).withColumn(
    "pente_tmin_decennie", (pente_min * 10).cast("double"))
save(tendance_station, "tendance_station")

tendance_pays = (tendance_station.groupBy("country")
                 .agg(F.avg("pente_tmax_decennie").alias("pente_tmax_decennie"),
                      F.avg("pente_tmin_decennie").alias("pente_tmin_decennie"),
                      F.countDistinct("station").alias("nb_stations"),
                      F.avg("tmax_moy_station").alias("tmax_moy"))
                 .join(countries, F.col("country") == F.col("code"), "left")
                 .select("country", "country_name", "pente_tmax_decennie",
                         "pente_tmin_decennie", "nb_stations", "tmax_moy"))
save(tendance_pays, "tendance_pays")

# ------------------------------------------------------- 8. jours extrêmes
tx = (g.where("element='TMAX'").groupBy("station", "country", "year")
      .agg(F.sum(F.when(F.col("value") >= 35, 1).otherwise(0)).alias("jours_tmax_ge_35"),
           F.max("value").alias("tmax_max_annee")))
tm = (g.where("element='TMIN'").groupBy("station", "year")
      .agg(F.sum(F.when(F.col("value") <= -20, 1).otherwise(0)).alias("jours_tmin_le_m20"),
           F.min("value").alias("tmin_min_annee")))
px = (g.where("element='PRCP'").groupBy("station", "year")
      .agg(F.sum(F.when(F.col("value") >= 50, 1).otherwise(0)).alias("jours_pluie_ge_50mm")))
save(tx.join(tm, ["station", "year"]).join(px, ["station", "year"], "left")
     .orderBy("station", "year"), "jours_extremes")

# ------------------------------------------------------------ 9. saisonnalité
saison = (g.where(F.col("element").isin("TMAX", "TMIN"))
         .groupBy("country", "month", "element").agg(F.avg("value").alias("v"))
         .groupBy("country", "month")
         .pivot("element").agg(F.first("v"))
         .orderBy("country", "month"))
save(saison, "saisonnalite_pays")

# --------------------------------------------------------------- 10. résumé
# métriques calculées sur le sous-ensemble réellement chargé (gold),
# taille brute = somme récursive de /raw dans HDFS
jvm = spark._jvm
fs = jvm.org.apache.hadoop.fs.FileSystem.get(
    jvm.java.net.URI.create(HDFS), spark._jsc.hadoopConfiguration())
raw_bytes = fs.getContentSummary(jvm.org.apache.hadoop.fs.Path("/raw")).getLength()
resume = spark.createDataFrame([{
    "nb_stations": g.select("station").distinct().count(),
    "nb_pays": g.select("country").distinct().count(),
    "nb_observations": nb_obs,
    "annee_min": int(g.agg(F.min("year")).collect()[0][0]),
    "annee_max": int(g.agg(F.max("year")).collect()[0][0]),
    "taille_raw_octets": raw_bytes,
    "nb_fichiers_raw": n_files,
    "traite_le": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
}])
save(resume, "resume", mongo=True)

log(f"BATCH TERMINÉ en {time.time()-t0:.0f}s — résultats dans "
    f"{HDFS}/results (CSV+Parquet) et MongoDB (db=ghcn)")

# pose le flag /results/_BATCH_DONE dans HDFS (via le client Hadoop de Spark)
try:
    jvm = spark._jvm
    uri = jvm.java.net.URI.create(HDFS)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, spark._jsc.hadoopConfiguration())
    p = jvm.org.apache.hadoop.fs.Path(f"{HDFS}/results/_BATCH_DONE")
    out = fs.create(p, True)
    out.write(f"batch ok {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}".encode())
    out.close()
    log("flag /results/_BATCH_DONE posé")
except Exception as e:  # noqa: BLE001
    log(f"pose du flag _BATCH_DONE échouée (non bloquant): {e}")

spark.stop()
