# =============================================================================
# energie_ml.py — Modèle de Machine Learning (Spark MLlib)
#   « Simuler une météo -> estimer la consommation électrique France »
#
#   Entrée  : HDFS /results/parquet/energie_meteo_jour (produit par
#             energie_batch.py : météo GHCN France × éCO2mix, 1 ligne / jour)
#   Modèles : - régression linéaire (référence, interprétable)
#             - Gradient Boosted Trees (non linéaire : courbe en « U »
#               chauffage / climatisation, effets calendaires)
#   Valid.  : découpage TEMPOREL (les 365 derniers jours = jeu de test)
#   Sorties : - modèle GBT sauvegardé dans HDFS /models/conso_gbt
#             - MongoDB db `energie` :
#                 ml_metriques   (RMSE, MAE, R², MAPE par modèle)
#                 ml_predictions (réel vs prédit sur la période de test)
#                 ml_importance  (importance des variables du GBT)
#                 ml_simulateur  (grille température × mois × jour semaine)
#                 ml_scenarios   (année de référence rejouée à +ΔT °C)
# =============================================================================
import os
import time

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression
from pyspark.sql import SparkSession, functions as F

HDFS = os.environ.get("HDFS_URI", "hdfs://namenode:8020")
MONGO = os.environ.get("MONGO_URI", "mongodb://mongo:27017")
IN = os.environ.get("ENERGIE_GOLD", f"{HDFS}/results/parquet/energie_meteo_jour")
MODEL_DIR = os.environ.get("MODEL_DIR", f"{HDFS}/models")
WRITE_MONGO = os.environ.get("WRITE_MONGO", "1") == "1"
T_CHAUFFAGE, T_CLIM = 18.0, 24.0

spark = (SparkSession.builder
         .appName("energie-ml")
         .config("spark.hadoop.fs.defaultFS", HDFS)
         .config("spark.sql.shuffle.partitions", "16")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")


def log(*a):
    print("[energie-ml]", *a, flush=True)


def save_mongo(df, name):
    log(f"-> energie.{name}: {df.count():,} lignes")
    if WRITE_MONGO:
        (df.write.format("com.mongodb.spark.sql.connector.MongoTableProvider")
         .mode("overwrite")
         .option("connection.uri", f"{MONGO}/energie.{name}")
         .save())


t0 = time.time()
data = (spark.read.parquet(IN)
        .where(F.col("tmoy_3j").isNotNull() & F.col("tmoy_veille").isNotNull())
        .withColumn("annee", F.col("annee").cast("int")))

# --------------------------------------------------------- 1. variables
# Uniquement des variables qu'on peut « simuler » : la météo (température
# du jour + inertie sur 3 jours) et le calendrier. L'année capte la tendance
# de fond (sobriété 2022, électrification...).
NUM = ["tmoy", "tmoy_3j", "tmoy_veille", "dju_chauffage", "dju_clim",
       "jour_annee", "weekend", "ferie", "annee"]
CAT = ["mois", "jour_semaine"]
CIBLE = "conso_moy_mw"

ohe = OneHotEncoder(inputCols=CAT, outputCols=[f"{c}_ohe" for c in CAT],
                    handleInvalid="keep")
assembler_lin = VectorAssembler(inputCols=NUM + [f"{c}_ohe" for c in CAT],
                                outputCol="features")
assembler_gbt = VectorAssembler(inputCols=NUM + CAT, outputCol="features")

# ------------------------------------------- 2. découpage temporel
date_max = data.agg(F.max("date")).collect()[0][0]
coupure = F.date_sub(F.lit(date_max), 365)
train = data.where(F.col("date") <= coupure).cache()
test = data.where(F.col("date") > coupure).cache()
log(f"apprentissage: {train.count():,} jours | test (365 derniers): {test.count():,}")

# --------------------------------------------------------- 3. modèles
lin = Pipeline(stages=[ohe, assembler_lin,
                       LinearRegression(featuresCol="features", labelCol=CIBLE,
                                        regParam=0.1, elasticNetParam=0.0)])
gbt = Pipeline(stages=[assembler_gbt,
                       GBTRegressor(featuresCol="features", labelCol=CIBLE,
                                    maxDepth=6, maxIter=150, stepSize=0.08,
                                    subsamplingRate=0.8, maxBins=64, seed=42)])

modeles = {"regression_lineaire": lin.fit(train), "gbt": gbt.fit(train)}


def metriques(pred, nom):
    ev = RegressionEvaluator(labelCol=CIBLE, predictionCol="prediction")
    mape = pred.agg(F.avg(F.abs(F.col(CIBLE) - F.col("prediction"))
                          / F.col(CIBLE))).collect()[0][0]
    return {"modele": nom,
            "rmse_mw": ev.evaluate(pred, {ev.metricName: "rmse"}),
            "mae_mw": ev.evaluate(pred, {ev.metricName: "mae"}),
            "r2": ev.evaluate(pred, {ev.metricName: "r2"}),
            "mape_pct": 100 * mape,
            "nb_jours_test": pred.count()}


resultats, preds = [], {}
for nom, m in modeles.items():
    p = m.transform(test).cache()
    preds[nom] = p
    r = metriques(p, nom)
    resultats.append(r)
    log(f"{nom:20s} RMSE={r['rmse_mw']:,.0f} MW  MAE={r['mae_mw']:,.0f} MW  "
        f"R²={r['r2']:.3f}  MAPE={r['mape_pct']:.2f} %")

save_mongo(spark.createDataFrame(resultats), "ml_metriques")

best = modeles["gbt"]
best.write().overwrite().save(f"{MODEL_DIR}/conso_gbt")
log(f"modèle GBT sauvegardé dans {MODEL_DIR}/conso_gbt")

# réel vs prédit sur la période de test
save_mongo(preds["gbt"].select(
    F.date_format("date", "yyyy-MM-dd").alias("date"), "tmoy",
    F.col(CIBLE).alias("conso_reelle_mw"),
    F.col("prediction").alias("conso_predite_gbt_mw"))
    .join(preds["regression_lineaire"].select(
        F.date_format("date", "yyyy-MM-dd").alias("date"),
        F.col("prediction").alias("conso_predite_lin_mw")), "date")
    .orderBy("date"), "ml_predictions")

# importance des variables (GBT)
imp = best.stages[-1].featureImportances.toArray().tolist()
save_mongo(spark.createDataFrame(
    [(v, float(i)) for v, i in zip(NUM + CAT, imp)], "variable string, importance double")
    .orderBy(F.desc("importance")), "ml_importance")

# ------------------------------------------ 4. simulateur (grille météo)
# température stable sur 3 jours, jour non férié, année la plus récente
annee_ref = int(data.agg(F.max("annee")).collect()[0][0])
temps = spark.range(-10, 36).select(F.col("id").cast("double").alias("tmoy"))
mois = spark.range(1, 13).select(F.col("id").cast("int").alias("mois"))
jsem = spark.range(1, 8).select(F.col("id").cast("int").alias("jour_semaine"))
grille = (temps.crossJoin(mois).crossJoin(jsem)
          .withColumn("tmoy_3j", F.col("tmoy"))
          .withColumn("tmoy_veille", F.col("tmoy"))
          .withColumn("dju_chauffage", F.greatest(F.lit(0.0), T_CHAUFFAGE - F.col("tmoy")))
          .withColumn("dju_clim", F.greatest(F.lit(0.0), F.col("tmoy") - T_CLIM))
          # jour de l'année ~ milieu du mois
          .withColumn("jour_annee", (F.col("mois") - 1) * 30 + 15)
          .withColumn("weekend", (F.col("jour_semaine") >= 6).cast("int"))
          .withColumn("ferie", F.lit(0))
          .withColumn("annee", F.lit(annee_ref)))
save_mongo(best.transform(grille)
           .select("tmoy", "mois", "jour_semaine", "annee",
                   F.col("prediction").alias("conso_predite_mw")),
           "ml_simulateur")

# ---------------------------------- 5. scénarios : année de réf. à +ΔT °C
# on rejoue la dernière année complète avec une météo décalée de ΔT
an_complet = (data.groupBy("annee").count().where("count >= 360")
              .agg(F.max("annee")).collect()[0][0])
ref = data.where(F.col("annee") == an_complet)
deltas = spark.createDataFrame([(d / 2,) for d in range(-10, 11)], "delta_t double")
scen = (ref.crossJoin(deltas)
        .withColumn("tmoy", F.col("tmoy") + F.col("delta_t"))
        .withColumn("tmoy_3j", F.col("tmoy_3j") + F.col("delta_t"))
        .withColumn("tmoy_veille", F.col("tmoy_veille") + F.col("delta_t"))
        .withColumn("dju_chauffage", F.greatest(F.lit(0.0), T_CHAUFFAGE - F.col("tmoy")))
        .withColumn("dju_clim", F.greatest(F.lit(0.0), F.col("tmoy") - T_CLIM)))
save_mongo(best.transform(scen).select(
    F.date_format("date", "yyyy-MM-dd").alias("date"), "delta_t", "tmoy",
    F.col(CIBLE).alias("conso_reelle_mw"),
    F.col("prediction").alias("conso_predite_mw"),
    F.lit(int(an_complet)).alias("annee_reference")), "ml_scenarios")

log(f"ML TERMINÉ en {time.time()-t0:.0f}s")
spark.stop()
