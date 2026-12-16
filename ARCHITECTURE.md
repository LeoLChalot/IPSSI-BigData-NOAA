# 🏗️ Architecture du pipeline Big Data — NOAA GHCN-Daily + Open-Meteo

Vue d'ensemble en un coup d'œil : **Ingestion → Stockage → Traitement → Visualisation**.

## Diagramme Mermaid

```mermaid
flowchart LR
    subgraph ING["🛰️ INGESTION"]
        direction TB
        NOAA["🌐 NOAA GHCN-Daily (HTTPS)"]
        OM["🌐 Open-Meteo API (temps réel)"]
        INIT["🐳 conteneur init (init.sh)<br/>télécharge → volume raw-data"]
        PROD["🐳 conteneur producer"]
        KAFKA[("🚌 Kafka · topic meteo-live<br/>kafka:9092")]
        NOAA --> INIT
        OM --> PROD --> KAFKA
    end

    subgraph STOCK["💾 STOCKAGE"]
        direction TB
        HDFS[("🗄️ HDFS · hdfs://namenode:8020<br/>NameNode + 2 DataNodes · réplication ×2")]
        RAW["📁 /raw/dly/*.dly · /raw/meta/*<br/>fichiers bruts tels que téléchargés"]
        GOLD["📁 /results/parquet/* · /results/csv/*<br/>couche gold + agrégats"]
        STR["📁 /streaming/*<br/>flux Kafka persisté en JSON"]
        MONGO[("🍃 MongoDB<br/>db ghcn.* (batch) · db meteo.* (live)")]
        HDFS --- RAW
        HDFS --- GOLD
        HDFS --- STR
    end

    subgraph TRAIT["⚙️ TRAITEMENT · Spark standalone"]
        direction TB
        SPARK["👾 master + worker"]
        BATCH["job BATCH · spark/jobs/ghcn_batch.py<br/>parse .dly (format fixe 269 car.) → explode 31 jours<br/>→ Parquet partitionné + agrégats"]
        STREAMJ["job STREAMING · spark/jobs/meteo_streaming.py<br/>Kafka → fenêtres glissantes 10 min"]
        SPARK --- BATCH
        SPARK --- STREAMJ
    end

    subgraph VISU["📊 VISUALISATION"]
        direction TB
        APP["🖥️ Dashboard Streamlit · :8501<br/>(MongoDB + WebHDFS)"]
        JUP["📓 Jupyter PySpark · :8888 · token bigdata"]
        MEX["🧭 mongo-express · :8081"]
    end

    INIT -->|"copie BRUT"| RAW
    KAFKA --> STREAMJ
    RAW --> BATCH
    BATCH -->|"Parquet partitionné + CSV"| GOLD
    BATCH -->|"agrégats"| MONGO
    STREAMJ -->|"JSON persisté"| STR
    STREAMJ --> MONGO
    MONGO --> APP
    HDFS -->|"WebHDFS"| APP
    HDFS --> JUP
    SPARK --- JUP
    MONGO --> MEX
```

## Alternative PlantUML (diagramme de composants)

```plantuml
@startuml Architecture GHCN / Open-Meteo
skinparam componentStyle uml
skinparam packageStyle rectangle
skinparam shadowing false

title Pipeline Big Data — NOAA GHCN-Daily + Open-Meteo

package "🛰️ INGESTION" {
  cloud "NOAA GHCN-Daily\n(HTTPS)" as NOAA
  cloud "Open-Meteo API\n(temps réel)" as OM
  component "conteneur init\n(init.sh)" as INIT
  component "conteneur producer" as PROD
  queue "Kafka\ntopic meteo-live" as KAFKA
}

package "💾 STOCKAGE" {
  database "HDFS — hdfs://namenode:8020\nNameNode + 2 DataNodes (réplication ×2)" as HDFS
  folder "/raw/dly/*.dly · /raw/meta/*\n(bruts)" as RAW
  folder "/results/parquet/* · /results/csv/*\n(gold + agrégats)" as GOLD
  folder "/streaming/* (JSON)" as STR
  database "MongoDB\nghcn.* (batch) · meteo.* (live)" as MONGO
}

package "⚙️ TRAITEMENT — Spark standalone" {
  component "master + worker" as SPARK
  component "job BATCH\nghcn_batch.py\nparse .dly (269 car.) → explode 31 jours" as BATCH
  component "job STREAMING\nmeteo_streaming.py\nKafka → fenêtres 10 min" as STREAMJ
}

package "📊 VISUALISATION" {
  component "Dashboard Streamlit :8501\n(MongoDB + WebHDFS)" as APP
  component "Jupyter PySpark :8888\ntoken bigdata" as JUP
  component "mongo-express :8081" as MEX
}

NOAA --> INIT
OM --> PROD
PROD --> KAFKA
INIT --> RAW : copie BRUT
RAW --> HDFS
KAFKA --> STREAMJ
HDFS --> BATCH
BATCH --> GOLD : Parquet partitionné + CSV
BATCH --> MONGO : agrégats (ghcn.*)
STREAMJ --> STR : JSON persisté
STR --> HDFS
STREAMJ --> MONGO : meteo.*
MONGO --> APP
HDFS --> APP : WebHDFS
HDFS --> JUP
SPARK --> JUP
MONGO --> MEX
SPARK --- BATCH
SPARK --- STREAMJ
@enduml
```

## Flux de données (légende)

| # | Flux | Détail |
|---|------|--------|
| 1 | `NOAA → init → HDFS /raw` | téléchargement HTTPS, copie BRUT des `.dly` et métadonnées |
| 2 | `Open-Meteo → producer → Kafka meteo-live` | données temps réel publiées sur le topic |
| 3 | `Kafka → job streaming → MongoDB meteo.* + HDFS /streaming` | fenêtres glissantes de 10 min |
| 4 | `HDFS /raw → job batch → Parquet/CSV + MongoDB ghcn.*` | parsing format fixe 269 car., explosion des 31 jours, agrégats |
| 5 | `MongoDB + HDFS → Streamlit :8501` | dashboard (WebHDFS) |
| 6 | `HDFS + Spark → Jupyter :8888`, `MongoDB → mongo-express :8081` | exploration interactive |
