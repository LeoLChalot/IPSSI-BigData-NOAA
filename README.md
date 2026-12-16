# 🌍 Projet Big Data — Architecture distribuée : Ingestion, Persistance, Traitement et Insights

**Dataset** : NOAA GHCN-Daily (climatologie mondiale) — 3 151 stations, 1763 → 2026, **> 2,3 Go de fichiers bruts** (`.dly`, format fixe), complété par un flux **temps réel** Open-Meteo (60 villes) ingéré via **Kafka**, et par la **consommation électrique française** [éCO2mix nationales consolidées et définitives](https://www.data.gouv.fr/datasets/donnees-eco2mix-nationales-consolidees-et-definitives) (RTE, data.gouv.fr, pas 30 min, 2012 →).

**Question étudiée** : quelle est la corrélation entre la météo et la consommation d'électricité en France ? Puis : un modèle entraîné sur nos données peut-il estimer la consommation à partir d'une météo simulée ?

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
| **Spark Master UI** | http://localhost:8080 | cluster Spark (1 master, 1 worker 12 cœurs / 6 Go) |
| **Jupyter** (PySpark) | http://localhost:8888 — token `bigdata` | notebooks d'analyse connectés au cluster |
| **mongo-express** | http://localhost:8081 | explorateur MongoDB |
| **Kafka** | localhost:9092 | broker KRaft, topic `meteo-live` (3 partitions) |
| **MongoDB** | localhost:27017 | bases `ghcn` (agrégats batch) et `meteo` (temps réel) |

Arrêt : `docker compose down` (les données sont conservées dans les volumes ; `down -v` pour tout effacer).

## 🏗️ Architecture

```text
┌────────────────────────── INGESTION ──────────────────────────┐
│  NOAA GHCN-Daily + RTE éCO2mix    Open-Meteo API (temps réel) │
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
│    /raw/energie/*.csv    éCO2mix national brut (RTE)           │
│    /models/conso_gbt     modèle Spark MLlib entraîné           │
│    /results/parquet/*    couche gold (observations journalières) │
│    /results/csv/*        agrégats (tendances, records, ...)    │
│    /streaming/*          flux Kafka persisté en JSON           │
│  MongoDB : `ghcn.*` (batch) · `meteo.*` (live) · `energie.*`    │
└────────────────────────────────────────────────────────────────┘
┌────────────────────────── TRAITEMENT ─────────────────────────┐
│  Spark standalone (master + worker)                            │
│   - job BATCH   spark/jobs/ghcn_batch.py        (spark-submit) │
│       parse .dly (format fixe 269 car.) → explode 31 jours     │
│       → Parquet partitionné + agrégats → CSV HDFS + MongoDB    │
│   - job ÉNERGIE  spark/jobs/energie_batch.py                    │
│       éCO2mix → jour, × météo GHCN France → corrélations        │
│   - job ML       spark/jobs/energie_ml.py   (Spark MLlib, GBT)  │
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
2. **Couche gold** : Parquet partitionné par `element`/`year` dans HDFS (~191 millions d'observations).
3. **Agrégats** écrits en CSV (HDFS `/results/csv`) **et** dans MongoDB (`ghcn.*`) :
   - `temp_annuelle_pays` — températures moyennes annuelles par pays
   - `tendance_station` / `tendance_pays` — pente de régression linéaire (°C/décennie) = réchauffement
   - `records_station` — records de chaleur / froid et leur date
   - `jours_extremes` — jours ≥ 35 °C, ≤ −20 °C, pluie ≥ 50 mm par station/année
   - `precip_annuelle_pays`, `saisonnalite_pays`, `resume`

## 🔌 Météo × Énergie (France)

Le job `spark/jobs/energie_batch.py` est lancé automatiquement après le batch GHCN :

1. **éCO2mix brut** (`/raw/energie/eco2mix-national-cons-def.csv`, 514 000 lignes au pas 15/30 min) → agrégation journalière : consommation moyenne / pointe / creux, production par filière, taux de CO₂ (seules les journées complètes sont gardées).
2. **Météo France** : depuis la couche gold GHCN, stations de France métropolitaine → Tmax, Tmin, Tmoy et précipitations nationales par jour (au moins 3 stations).
3. **Jointure par date**, puis ajout des variables calendaires : jour de la semaine, week-end, **jours fériés** (calculés, Pâques inclus), saison, **degrés-jours** de chauffage (< 18 °C) et de climatisation (> 24 °C), température lissée sur 3 jours (inertie des bâtiments).
4. Sorties : couche gold Parquet `/results/parquet/energie_meteo_jour` (**dataset du modèle ML**) ; agrégats CSV `/results/csv/energie_*` et MongoDB `energie.*` :
   - `energie_correlation_{globale,saison,mois,annee}` — coefficient de Pearson (`F.corr`) entre la conso et chaque variable météo
   - `energie_par_temperature` — courbe de thermosensibilité (conso moyenne par classe de 1 °C)
   - `energie_thermosensibilite` — gradient d'hiver en MW/°C par année (régression sur les jours ouvrés à T < 15 °C)
   - `energie_mensuelle`, `energie_records_pointe`

**Premiers résultats** (2012 → 2026) : corrélation conso ↔ température **-0,84** (de -0,78 à -0,79 selon la saison, **+0,20 l'été** à cause de la climatisation), et un **gradient d'hiver de ~2 200 MW par °C**, du même ordre que les ~2 400 MW/°C publiés par RTE.

### 🤖 Modèle de Machine Learning (`spark/jobs/energie_ml.py`)

- **Objectif** : estimer la consommation journalière à partir d'une météo (réelle ou simulée) et du calendrier.
- **Variables** : Tmoy, Tmoy sur 3 jours, Tmoy de la veille, degrés-jours, mois, jour de la semaine, week-end, férié, jour de l'année, année (tendance de fond).
- **Modèles Spark MLlib** : régression linéaire (référence) et **Gradient Boosted Trees**.
- **Validation temporelle** : les 365 derniers jours ne servent jamais à l'entraînement.

| Modèle | RMSE | MAE | MAPE | R² |
|---|---|---|---|---|
| Régression linéaire | 2 414 MW | 1 871 MW | 3,8 % | 0,925 |
| **GBT** | **1 765 MW** | **1 294 MW** | **2,5 %** | **0,960** |

- Le modèle est sauvegardé dans HDFS `/models/conso_gbt` (rechargeable avec `PipelineModel.load`).
- **Simulateur** (`energie.ml_simulateur`) : grille température × mois × jour de la semaine, que le dashboard interroge en direct.
- **Scénarios** (`energie.ml_scenarios`) : la dernière année complète est rejouée avec une météo décalée de ΔT ∈ [-5 ; +5] °C. Par exemple, avec la météo réelle 2025, le modèle prédit 443,0 TWh pour 443,9 TWh mesurés ; à +2 °C, il prédit environ -14 TWh.
- Limite : un modèle à base d'arbres n'extrapole pas, donc les prédictions plafonnent hors de la plage de températures observée (en dessous de -6 °C environ).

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
| Traitement distribué | **Spark** (standalone master/worker) | parsing + agrégations sur > 2,3 Go, Structured Streaming pour Kafka |
| Temps réel | **Kafka** (KRaft, sans ZooKeeper) | topic `meteo-live`, 3 partitions, conso par Spark |
| Persistance requêtable | **MongoDB** (+ mongo-express) | agrégats batch + documents live, requêtés par le dashboard |
| Exploration interactive | **Jupyter** (PySpark) | notebooks connectés au cluster Spark et à HDFS |
| Machine Learning | **Spark MLlib** (GBT + régression linéaire) | entraînement distribué sur la couche gold HDFS, sans quitter Spark |
| Visualisation | **Streamlit** + Plotly | dashboard interactif de démo |
| Orchestration | **Docker Compose** | `docker compose up -d` lance tout, zéro config manuelle |

## 📁 Arborescence

```text
├── docker-compose.yml        # orchestration complète (12 services)
├── init.sh                   # script de récupération des données (conteneur `init`)
├── members.md                # membres du groupe
├── README.md / DEMO.md       # doc + scénario de présentation
├── Makefile                  # raccourcis (up, logs, clean, ...)
├── data/stations.txt         # sélection des 3151 stations GHCN téléchargées
├── docker/                   # Dockerfiles (init, producer, dashboard)
├── producer/                 # producteur Kafka (Open-Meteo -> meteo-live)
├── spark/
│   ├── run_batch.sh          # attend /raw/_READY puis spark-submit le batch
│   ├── run_streaming.sh      # spark-submit le streaming Kafka
│   └── jobs/                 # ghcn_batch.py, energie_batch.py, energie_ml.py, meteo_streaming.py
├── notebooks/                # 01 analyse GHCN (Spark/HDFS), 02 météo live (Mongo)
└── dashboard/                # app Streamlit (MongoDB + WebHDFS)
```

## 🔁 Rejouer une étape

```bash
docker compose up -d init            # re-télécharge / recharge HDFS (idempotent)
docker compose up spark-batch        # rejoue le batch GHCN + énergie + ML (écrase /results)
docker compose logs -f spark-streaming producer   # suivre le temps réel
```
