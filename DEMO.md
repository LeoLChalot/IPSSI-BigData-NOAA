# 🎤 DEMO.md — scénario de présentation orale (10–15 min)

> Le livrable est le projet lui-même : on présente l'architecture puis on fait la **démonstration live**.

## 0. Préparation (avant le jury)

```bash
docker compose up -d                 # tout démarre automatiquement
docker compose logs -f init           # attendre "OK: 3151 stations ... dans HDFS /raw"
docker compose logs -f spark-batch    # attendre "BATCH TERMINÉ" (~10-20 min)
```

Pré-ouvrir dans le navigateur : http://localhost:8501 (dashboard), http://localhost:9870 (HDFS), http://localhost:8080 (Spark), http://localhost:8888 (Jupyter, token `bigdata`), http://localhost:8081 (mongo-express).

## 1. Introduction (1 min)

"Architecture Big Data distribuée complète : ingestion, persistance, traitement, insights.
Dataset : **NOAA GHCN-Daily**, la base climatologique mondiale — **3 151 stations**, de **1763 à 2026**, **> 2,3 Go de fichiers bruts** (> 2 Go exigés), complétée par un flux **temps réel** météo de 60 villes via **Kafka**."

## 2. Architecture (2 min) — montrer le schéma du README

- `docker compose up -d` → 12 conteneurs : HDFS (NameNode + 2 DataNodes), Spark (master + worker), Kafka (KRaft), MongoDB + mongo-express, producteur Kafka, init, Jupyter, dashboard.
- Montrer `docker compose ps`.

## 3. Ingestion & stockage distribué (2 min)

- Montrer `init.sh` (script de récupération exécuté par le conteneur `init`) : télécharge les `.dly` bruts + métadonnées dans le **volume** `raw-data`, puis les copie **tels quels** dans **HDFS** via WebHDFS.
- Montrer dans l'UI HDFS (http://localhost:9870) : `/raw/dly` (3 151 fichiers, ~2,3 Go, répliqués ×2), `/raw/meta`.
- `docker compose logs init | tail` → taille téléchargée.

## 4. Traitement Spark batch (3 min)

- Montrer `spark/jobs/ghcn_batch.py` : parsing format fixe, explode des 31 jours, jointure stations, agrégats.
- Montrer Spark UI (http://localhost:8080) : application `ghcn-batch` terminée, executors.
- Montrer HDFS `/results` : Parquet gold + CSV agrégés.
- Montrer mongo-express (http://localhost:8081) : base `ghcn`, collections `tendance_pays`, `records_station`, `temp_annuelle_pays`, `resume`.

## 5. Temps réel Kafka (2 min)

- `docker compose logs producer | tail` → "60/60 observations envoyées".
- Montrer `spark/jobs/meteo_streaming.py` + Spark UI : application `meteo-streaming` **en cours d'exécution** (RUNNING).
- mongo-express : base `meteo`, collections `live_ville` / `live_window` qui **grossissent en direct** (rafraîchir).

## 6. Dashboard — la démo (3 min) — http://localhost:8501

- **Vue d'ensemble** : KPIs (stations, pays, ~191 millions d'observations, période, taille HDFS).
- **Climat historique** : courbe de la température mondiale 1763→2026, top 20 des pays qui se réchauffent le plus, carte des stations, records de chaleur/froid, jours extrêmes, saisonnalité.
- **Météo temps réel** : carte live des 60 villes (auto-refresh 30 s), évolution par fenêtres de 10 min.
- **HDFS & architecture** : volumétrie /raw, /results, /streaming en direct.

## 6 bis. Météo × Énergie (3 min) — page « 🔌 Météo × Énergie (France) »

- Expliquer l'enrichissement : **éCO2mix** (RTE, data.gouv.fr) déposé brut dans HDFS `/raw/energie`, puis joint par Spark à la météo GHCN des stations françaises (`spark/jobs/energie_batch.py`).
- **Corrélation** : nuage conso vs température (forme en « crosse de hockey »), corrélation **-0,84**, carte de chaleur par saison (le signe s'inverse l'été à cause de la clim).
- **Thermosensibilité** : ~**2 200 MW par °C** en hiver, à comparer aux ~2 400 MW/°C publiés par RTE.
- **Modèle IA** (`spark/jobs/energie_ml.py`, Spark MLlib) : GBT avec R² 0,96 et MAPE 2,5 % sur la dernière année, jamais vue à l'entraînement ; courbe réel vs prédit.
- **Simulateur** : bouger le curseur de température (« et si demain il faisait -5 °C en janvier ? ») ; **scénario ΔT** : rejouer 2025 à +2 °C → environ -14 TWh.

## 7. Jupyter (1 min) — http://localhost:8888 (token `bigdata`)

- Ouvrir `01_analyse_climat_ghcn.ipynb` : le notebook se connecte au **cluster Spark** (`spark://spark-master:7077`) et lit **HDFS** — rejouer une cellule (ex: carte des tendances).
- Ouvrir `02_meteo_temps_reel.ipynb` : lecture MongoDB du flux live + relecture du flux brut depuis HDFS avec Spark.

## 8. Conclusion (1 min)

- Exigences couvertes : HDFS (bruts + CSV), Spark (batch + streaming), Kafka (temps réel), > 2 Go, `init.sh` dans un conteneur Docker, `members.md`, `docker compose` unique, dashboard interactif.
- Partie ML : modèle de consommation électrique en fonction de la météo (Spark MLlib), avec simulateur et scénarios.
- Pistes : brancher le flux éCO2mix temps réel sur Kafka et le comparer aux prédictions du modèle avec la météo live ; prévision J+1 à partir des prévisions météo ; alertes de type Ecowatt.

## ❓ Questions probables du jury

- *Pourquoi GHCN-Daily ?* Base publique NOAA, volumétrie > 2 Go, historique long (1763), métadonnées riches (stations/pays), format fixe idéal pour démo Spark.
- *Pourquoi Kafka en KRaft ?* Plus simple (sans ZooKeeper), moderne, suffisant en single-node pour la démo.
- *Pourquoi MongoDB en plus de HDFS ?* HDFS = stockage distribué des bruts/résultats ; Mongo = persistance requêtable (JSON) pour le dashboard et le temps réel.
- *La réplication HDFS ?* 2 DataNodes, `dfs.replication=2` (visible dans l'UI NameNode).
