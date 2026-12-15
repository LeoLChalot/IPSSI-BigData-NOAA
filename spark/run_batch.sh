#!/usr/bin/env bash
# Lance le job Spark BATCH une fois que init.sh a posé /raw/_READY dans HDFS.
set -euo pipefail

HDFS_URI=${HDFS_URI:-hdfs://namenode:8020}
NN_HTTP=${WEBHDFS_URL:-http://namenode:9870}
MASTER=${SPARK_MASTER_URL:-spark://spark-master:7077}

ready() {
  NN_HTTP="$NN_HTTP" python3 - <<'PY'
import os, sys, urllib.request
try:
    urllib.request.urlopen(
        os.environ["NN_HTTP"] + "/webhdfs/v1/raw/_READY?op=GETFILESTATUS",
        timeout=10).read()
    sys.exit(0)
except Exception:
    sys.exit(1)
PY
}

echo "[run_batch] attente du flag /raw/_READY dans HDFS..."
READY=0
for i in $(seq 1 720); do
  if ready; then READY=1; break; fi
  sleep 10
done
if [ "$READY" != "1" ]; then
  echo "[run_batch] ERREUR: /raw/_READY introuvable après 2h d'attente" >&2
  exit 1
fi
echo "[run_batch] données brutes présentes dans HDFS -> lancement de spark-submit"

spark-submit \
  --master "${MASTER}" \
  --deploy-mode client \
  --driver-memory 1g \
  --conf spark.executor.memory=1500m \
  --conf spark.executor.cores=4 \
  --conf spark.cores.max=8 \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.sql.shuffle.partitions=32 \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.hadoop.fs.defaultFS="${HDFS_URI}" \
  --conf spark.hadoop.dfs.replication=2 \
  --packages org.mongodb.spark:mongo-spark-connector_2.12:10.4.1 \
  /jobs/ghcn_batch.py

echo "[run_batch] FIN (le flag /results/_BATCH_DONE est posé par le job)"
