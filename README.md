# 🌍 Projet Big Data — Architecture distribuée : Ingestion, Persistance, Traitement et Insights

**Dataset** : NOAA GHCN-Daily (climatologie mondiale) — 1 069 stations, 1814 → 2026, **> 4 Go de fichiers bruts** (`.dly`, format fixe), complété par un flux **temps réel** Open-Meteo (60 villes) ingéré via **Kafka**.

## 🚀 Lancement (tout est automatisé)

```bash
docker compose up -d          # démarre TOUT le pipeline
# le conteneur `init` télécharge les données bruts dans un volume, les copie dans HDFS,
# puis le job Spark batch se lance automatiquement, puis le streaming Kafka démarre.
docker compose logs -f init spark-batch   # suivre la progression
```

| Service | URL | Rôle |
|---|---|---|
| **Dashboard** (Streamlit) | http://localhost:8501 | tableau de bord interactif (batch + temps réel) |
| **HDFS NameNode UI / WebHDFS** | http://localhost:9870 | stockage distribué (2 DataNodes, réplication ×2) |
| **Spark Master UI** | http://localhost:8080 | cluster Spark (1 master, 1 worker 8 cœurs / 4 Go) |
| **Jupyter** (PySpark) | http://localhost:8888 — token `bigdata` | notebooks d'analyse connectés au cluster |
| **mongo-express** | http://localhost:8081 | explorateur MongoDB |
| **Kafka** | localhost:9092 | broker KRaft, topic `meteo-live` (3 partitions) |
| **MongoDB** | localhost:27017 | bases `ghcn` (agrégats batch) et `meteo` (temps réel) |

Arrêt : `docker compose down` (les données sont conservées dans les volumes ; `down -v` pour tout effacer).

## 🏗️ Architecture

```text
┌────────────────────────── INGESTION ──────────────────────────┐
│  NOAA GHCN-Daily (HTTPS)          Open-Meteo API (temps réel) │
│        │                                    │                  │
│        ▼                                    ▼                  │
│  conteneur `init` (init.sh)          conteneur `producer`       │
│  télécharge dans le volume           publie dans Kafka          │
│  raw-data puis copie BRUT            topic `meteo-live`         │
│  dans HDFS /raw  ───────────────►  hdfs://namenode:8020         │
└────────────────────────────────────────────────────────────────┘
┌────────────────────────── STOCKAGE ──────────────────────────┐
│  HDFS : NameNode + 2 DataNodes (réplication 2)                  │
│    /raw/dly/*.dly        fichiers bruts tels que téléchargés   │
│    /raw/meta/*          stations, inventaire, pays, readme    │
│    /results/parquet/*    couche gold (observations journalières) │
│    /results/csv/*        agrégats (tendances, records, ...)    │
│    /streaming/*          flux Kafka persisté en JSON           │
│  MongoDB : db `ghcn.*` (agrégats batch) + db `meteo.*` (live)   │
└────────────────────────────────────────────────────────────────┘
┌────────────────────────── TRAITEMENT ─────────────────────────┐
│  Spark standalone (master + worker)                            │
│   - job BATCH   spark/jobs/ghcn_batch.py        (spark-submit) │
│       parse .dly (format fixe 269 car.) → explode 31 jours     │
│       → Parquet partitionné + agrégats → CSV HDFS + MongoDB    │
│   - job STREAMING spark/jobs/meteo_streaming.py                 │
│       Kafka → fenêtres glissantes 10 min → MongoDB + HDFS       │
└────────────────────────────────────────────────────────────────┘
┌────────────────────────── VISUALISATION ──────────────────────┐
│  Dashboard Streamlit (MongoDB + WebHDFS)      :8501             │
│  Jupyter PySpark (Spark cluster + HDFS)     :8888  token bigdata│
│  mongo-express                              :8081              │
└────────────────────────────────────────────────────────────────┘
```

## 📊 Traitements Spark réalisés (batch)

1. **Parsing** des fichiers `.dly` (format fixe) : découpe par colonnes, `explode` des 31 valeurs journalières, filtrage des manquants (`-9999`), conversion d'unités (dixièmes de °C/mm).
2. **Couche gold** : Parquet partitionné par `element`/`year` dans HDFS (~centaines de millions d'observations).
3. **Agrégats** écrits en CSV (HDFS `/results/csv`) **et** dans MongoDB (`ghcn.*`) :
   - `temp_annuelle_pays` — températures moyennes annuelles par pays
   - `tendance_station` / `tendance_pays` — pente de régression linéaire (°C/décennie) = réchauffement
   - `records_station` — records de chaleur / froid et leur date
   - `jours_extremes` — jours ≥ 35 °C, ≤ −20 °C, pluie ≥ 50 mm par station/année
   - `precip_annuelle_pays`, `saisonnalite_pays`, `resume`

## ⚡ Temps réel (Kafka)

- `producer/meteo_producer.py` interroge l'API **Open-Meteo** (gratuite, sans clé) toutes les 60 s pour **60 villes** et publie dans le topic `meteo-live`.
- `spark/jobs/meteo_streaming.py` (Structured Streaming, watermark 15 min, fenêtres 10 min) écrit :
  - le flux brut JSON dans HDFS `/streaming/meteo-live`,
  - l'état courant par ville dans `meteo.live_ville`,
  - les fenêtres glissantes dans `meteo.live_window` + HDFS.

## 🧱 Justification de la stack

| Besoin | Choix | Pourquoi |
|---|---|---|
| Stockage distribué des bruts | **HDFS** (NameNode + 2 DataNodes) | exigé par le sujet ; réplication ×2, WebHDFS pour l'upload |
| Traitement distribué | **Spark** (standalone master/worker) | parsing + agrégations sur > 4 Go, Structured Streaming pour Kafka |
| Temps réel | **Kafka** (KRaft, sans ZooKeeper) | topic `meteo-live`, 3 partitions, conso par Spark |
| Persistance requêtable | **MongoDB** (+ mongo-express) | agrégats batch + documents live, requêtés par le dashboard |
| Exploration interactive | **Jupyter** (PySpark) | notebooks connectés au cluster Spark et à HDFS |
| Visualisation | **Streamlit** + Plotly | dashboard interactif de démo |
| Orchestration | **Docker Compose** | `docker compose up -d` lance tout, zéro config manuelle |

## 📁 Arborescence

```text
├── docker-compose.yml        # orchestration complète (12 services)
├── init.sh                   # script de récupération des données (conteneur `init`)
├── members.md                # membres du groupe
├── README.md / DEMO.md       # doc + scénario de présentation
├── Makefile                  # raccourcis (up, logs, clean, ...)
├── data/stations.txt         # sélection des 1069 stations GHCN téléchargées
├── docker/                   # Dockerfiles (init, producer, dashboard)
├── producer/                 # producteur Kafka (Open-Meteo -> meteo-live)
├── spark/
│   ├── run_batch.sh          # attend /raw/_READY puis spark-submit le batch
│   ├── run_streaming.sh      # spark-submit le streaming Kafka
│   └── jobs/                 # ghcn_batch.py, meteo_streaming.py
├── notebooks/                # 01 analyse GHCN (Spark/HDFS), 02 météo live (Mongo)
└── dashboard/                # app Streamlit (MongoDB + WebHDFS)
```

## 🔁 Rejouer une étape

```bash
docker compose up -d init            # re-télécharge / recharge HDFS (idempotent)
docker compose up spark-batch        # rejoue le batch (écrase /results)
docker compose logs -f spark-streaming producer   # suivre le temps réel
```
