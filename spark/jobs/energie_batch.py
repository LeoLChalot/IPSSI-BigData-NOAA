# =============================================================================
# energie_batch.py — Job Spark BATCH « Météo × Énergie » (France)
#
#   HDFS /raw/energie/eco2mix-national-cons-def.csv
#        (RTE éCO2mix national consolidé/définitif, pas 15/30 min, 2012 → )
#   HDFS /results/parquet/observations   (couche gold GHCN produite par
#        ghcn_batch.py : on garde les stations de France métropolitaine)
#
#   -> agrégation journalière de la consommation / production électrique
#   -> température moyenne nationale journalière (moyenne des stations FR)
#   -> jointure par date + variables calendaires (jour, mois, férié, DJU)
#   -> couche gold Parquet  /results/parquet/energie_meteo_jour  (= dataset ML)
#   -> agrégats (corrélations, thermosensibilité, mensuel) en CSV HDFS
#      /results/csv/energie_*  +  MongoDB db `energie`
# =============================================================================
import os
import time
from datetime import date, timedelta

from pyspark.sql import SparkSession, Window, functions as F

HDFS = os.environ.get("HDFS_URI", "hdfs://namenode:8020")
MONGO = os.environ.get("MONGO_URI", "mongodb://mongo:27017")
RAW_ECO2MIX = os.environ.get(
    "ECO2MIX_PATH", f"{HDFS}/raw/energie/eco2mix-national-cons-def.csv")
GOLD_GHCN = os.environ.get("GHCN_GOLD", f"{HDFS}/results/parquet/observations")
OUT = os.environ.get("RESULTS_DIR", f"{HDFS}/results")
WRITE_MONGO = os.environ.get("WRITE_MONGO", "1") == "1"

# seuils des degrés-jours (convention météo-France / RTE)
T_CHAUFFAGE = 18.0   # en dessous : besoin de chauffage
T_CLIM = 24.0        # au-dessus  : besoin de climatisation

spark = (SparkSession.builder
         .appName("energie-meteo-batch")
         .config("spark.hadoop.fs.defaultFS", HDFS)
         .config("spark.sql.shuffle.partitions", "32")
         .config("spark.sql.adaptive.enabled", "true")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")


def log(*a):
    print("[energie-batch]", *a, flush=True)


t0 = time.time()

# ----------------------------------------------------- 1. éCO2mix brut (CSV)
eco = (spark.read
       .option("header", "true")
       .option("sep", ";")
       .option("encoding", "UTF-8")
       .csv(RAW_ECO2MIX))
# l'export ODRE commence par un BOM UTF-8 collé au 1er nom de colonne
eco = eco.toDF(*[c.replace("﻿", "").strip() for c in eco.columns])
log(f"éCO2mix: {len(eco.columns)} colonnes lues depuis {RAW_ECO2MIX}")

MESURES = ["consommation", "nucleaire", "eolien", "solaire", "hydraulique",
           "gaz", "charbon", "fioul", "bioenergies", "pompage",
           "ech_physiques", "taux_co2"]
for c in MESURES:
    eco = eco.withColumn(c, F.col(c).cast("double"))

# `date` et `heure` sont en heure légale française -> journée « locale »,
# cohérente avec les journées GHCN des stations françaises.
eco = (eco.withColumn("date", F.to_date("date", "yyyy-MM-dd"))
       .where(F.col("date").isNotNull()))

# Consommation renseignée au pas 30 min (les quarts d'heure intermédiaires
# sont vides) : on agrège uniquement les pas où la mesure existe.
energie_jour = (eco.groupBy("date").agg(
    F.avg("consommation").alias("conso_moy_mw"),
    F.max("consommation").alias("conso_pointe_mw"),
    F.min("consommation").alias("conso_creux_mw"),
    F.count("consommation").alias("nb_pas_conso"),
    *[F.avg(c).alias(f"{c}_moy_mw") for c in
      ("nucleaire", "eolien", "solaire", "hydraulique", "gaz", "charbon",
       "fioul", "bioenergies", "ech_physiques")],
    F.avg("taux_co2").alias("taux_co2_g_kwh"))
    # journée complète = 48 pas de 30 min (46/50 aux changements d'heure)
    .where(F.col("nb_pas_conso") >= 44)
    # énergie consommée sur la journée (GWh) = puissance moyenne × 24 h
    .withColumn("conso_gwh", F.col("conso_moy_mw") * 24 / 1000))
log(f"journées éCO2mix complètes: {energie_jour.count():,}")

# ---------------------------------------- 2. météo France (gold GHCN, Spark)
# stations françaises de métropole (on exclut l'outre-mer via lat/lon)
g = (spark.read.parquet(GOLD_GHCN)
     .where((F.col("country") == "FR")
            & F.col("lat").between(41.0, 51.5)
            & F.col("lon").between(-5.5, 10.0)
            & F.col("element").isin("TMAX", "TMIN", "PRCP")
            & (F.col("year") >= 2011)))

station_jour = (g.groupBy("station", "date")
                .pivot("element", ["TMAX", "TMIN", "PRCP"])
                .agg(F.first("value"))
                # contrôle qualité minimal : valeurs physiquement plausibles
                .where(F.col("TMAX").isNull() | F.col("TMAX").between(-30, 50))
                .where(F.col("TMIN").isNull() | F.col("TMIN").between(-40, 40)))

meteo_jour = (station_jour.groupBy("date").agg(
    F.avg("TMAX").alias("tmax"),
    F.avg("TMIN").alias("tmin"),
    F.avg(F.when(F.col("TMAX").isNotNull() & F.col("TMIN").isNotNull(),
                 (F.col("TMAX") + F.col("TMIN")) / 2)).alias("tmoy"),
    F.avg("PRCP").alias("prcp_mm"),
    F.countDistinct(F.when(F.col("TMAX").isNotNull(), F.col("station")))
     .alias("nb_stations"))
    .where(F.col("tmoy").isNotNull() & (F.col("nb_stations") >= 3)))
log(f"journées météo France (>= 3 stations): {meteo_jour.count():,}")

# ------------------------------------------- 3. calendrier (jours fériés FR)


def paques(annee: int) -> date:
    """Dimanche de Pâques (algorithme de Butcher / Meeus)."""
    a, b, c = annee % 19, annee // 100, annee % 100
    d, e = b // 4, b % 4
    f = (b + 8) // 25
    g_ = (b - f + 1) // 3
    h = (19 * a + b - d - g_ + 15) % 30
    i, k = c // 4, c % 4
    l_ = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l_) // 451
    mois = (h + l_ - 7 * m + 114) // 31
    jour = ((h + l_ - 7 * m + 114) % 31) + 1
    return date(annee, mois, jour)


feries = []
for an in range(2011, date.today().year + 2):
    p = paques(an)
    for d in (date(an, 1, 1), date(an, 5, 1), date(an, 5, 8), date(an, 7, 14),
              date(an, 8, 15), date(an, 11, 1), date(an, 11, 11), date(an, 12, 25),
              p + timedelta(days=1), p + timedelta(days=39), p + timedelta(days=50)):
        feries.append((d, 1))
feries_df = spark.createDataFrame(feries, "date date, ferie int").dropDuplicates(["date"])

# ------------------------------------------------- 4. jointure météo × énergie
w_date = Window.orderBy("date")
jour = (energie_jour.join(meteo_jour, "date", "inner")
        .join(F.broadcast(feries_df), "date", "left")
        .fillna({"ferie": 0})
        .withColumn("annee", F.year("date"))
        .withColumn("mois", F.month("date"))
        .withColumn("jour_annee", F.dayofyear("date"))
        # 1 = lundi ... 7 = dimanche
        .withColumn("jour_semaine", ((F.dayofweek("date") + 5) % 7) + 1)
        .withColumn("weekend", (F.col("jour_semaine") >= 6).cast("int"))
        .withColumn("saison",
                    F.when(F.col("mois").isin(12, 1, 2), "hiver")
                    .when(F.col("mois").isin(3, 4, 5), "printemps")
                    .when(F.col("mois").isin(6, 7, 8), "été")
                    .otherwise("automne"))
        .withColumn("dju_chauffage", F.greatest(F.lit(0.0), T_CHAUFFAGE - F.col("tmoy")))
        .withColumn("dju_clim", F.greatest(F.lit(0.0), F.col("tmoy") - T_CLIM))
        # inertie thermique des bâtiments : température lissée sur 3 jours
        .withColumn("tmoy_3j", F.avg("tmoy").over(w_date.rowsBetween(-2, 0)))
        .withColumn("tmoy_veille", F.lag("tmoy", 1).over(w_date))
        .orderBy("date"))

jour = jour.cache()
nb_jours = jour.count()
log(f"jours appariés météo × énergie: {nb_jours:,}")

jour.write.mode("overwrite").partitionBy("annee") \
    .parquet(f"{OUT}/parquet/energie_meteo_jour")
log(f"gold Parquet -> {OUT}/parquet/energie_meteo_jour")


def save(df, name):
    n = df.count()
    log(f"-> {name}: {n:,} lignes")
    df.coalesce(1).write.mode("overwrite").option("header", "true") \
        .csv(f"{OUT}/csv/{name}")
    if WRITE_MONGO:
        (df.write.format("com.mongodb.spark.sql.connector.MongoTableProvider")
         .mode("overwrite")
         .option("connection.uri", f"{MONGO}/energie.{name}")
         .save())


# série journalière complète (dashboard : nuages de points, séries temporelles)
save(jour.withColumn("date", F.date_format("date", "yyyy-MM-dd")),
     "energie_meteo_jour")

# ------------------------------------------------------ 5. corrélations
VARS_METEO = ["tmoy", "tmax", "tmin", "prcp_mm", "dju_chauffage", "dju_clim"]


def correlations(df, *keys):
    aggs = [F.corr("conso_moy_mw", v).alias(f"corr_{v}") for v in VARS_METEO]
    aggs += [F.corr("eolien_moy_mw", "tmoy").alias("corr_eolien_tmoy"),
             F.corr("solaire_moy_mw", "tmax").alias("corr_solaire_tmax"),
             F.count("*").alias("nb_jours")]
    return df.groupBy(*keys).agg(*aggs) if keys else df.agg(*aggs)


save(correlations(jour).withColumn("perimetre", F.lit("global")),
     "energie_correlation_globale")
save(correlations(jour, "saison").orderBy("saison"), "energie_correlation_saison")
save(correlations(jour, "mois").orderBy("mois"), "energie_correlation_mois")
save(correlations(jour, "annee").orderBy("annee"), "energie_correlation_annee")

# ------------------------------------- 6. thermosensibilité (MW par °C)
# consommation moyenne par classe de 1 °C (courbe en « U » chauffage/clim)
save(jour.withColumn("classe_tmoy", F.floor("tmoy").cast("int"))
     .groupBy("classe_tmoy")
     .agg(F.avg("conso_moy_mw").alias("conso_moy_mw"),
          F.avg(F.when(F.col("weekend") == 0, F.col("conso_moy_mw")))
           .alias("conso_moy_mw_ouvre"),
          F.avg(F.when(F.col("weekend") == 1, F.col("conso_moy_mw")))
           .alias("conso_moy_mw_weekend"),
          F.count("*").alias("nb_jours"))
     .orderBy("classe_tmoy"),
     "energie_par_temperature")


def pente(x, y):
    """Pente de la régression linéaire y = a·x + b (moindres carrés)."""
    return (F.covar_samp(x, y) / F.var_samp(x)).alias("pente_mw_par_degre")


# gradient d'hiver « à la RTE » : jours ouvrés non fériés, tmoy < 15 °C
thermo = (jour.where((F.col("weekend") == 0) & (F.col("ferie") == 0)
                     & (F.col("tmoy") < 15))
          .groupBy("annee")
          .agg(pente("tmoy", "conso_moy_mw"),
               F.corr("tmoy", "conso_moy_mw").alias("corr"),
               F.count("*").alias("nb_jours"))
          .orderBy("annee"))
save(thermo, "energie_thermosensibilite")

# ------------------------------------------------------------ 7. mensuel
save(jour.groupBy("annee", "mois")
     .agg(F.sum("conso_gwh").alias("conso_gwh"),
          F.avg("conso_moy_mw").alias("conso_moy_mw"),
          F.max("conso_pointe_mw").alias("conso_pointe_mw"),
          F.avg("tmoy").alias("tmoy"),
          F.sum("dju_chauffage").alias("dju_chauffage"),
          F.sum("dju_clim").alias("dju_clim"),
          F.avg("nucleaire_moy_mw").alias("nucleaire_moy_mw"),
          F.avg("eolien_moy_mw").alias("eolien_moy_mw"),
          F.avg("solaire_moy_mw").alias("solaire_moy_mw"),
          F.avg("hydraulique_moy_mw").alias("hydraulique_moy_mw"),
          F.avg("gaz_moy_mw").alias("gaz_moy_mw"),
          F.avg("taux_co2_g_kwh").alias("taux_co2_g_kwh"))
     .orderBy("annee", "mois"),
     "energie_mensuelle")

# ------------------------------------------------ 8. jours records (pointes)
save(jour.orderBy(F.desc("conso_pointe_mw")).limit(30)
     .select(F.date_format("date", "yyyy-MM-dd").alias("date"),
             "conso_pointe_mw", "conso_moy_mw", "tmoy", "tmin", "tmax",
             "jour_semaine", "ferie"),
     "energie_records_pointe")

log(f"ÉNERGIE × MÉTÉO TERMINÉ en {time.time()-t0:.0f}s "
    f"(Parquet + CSV HDFS, MongoDB db=energie)")
spark.stop()
