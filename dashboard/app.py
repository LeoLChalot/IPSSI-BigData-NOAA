# =============================================================================
# Dashboard Streamlit — projet Big Data Climat
#   - partie batch : MongoDB db `ghcn` (agrégats produits par le job Spark)
#   - temps réel   : MongoDB db `meteo` (flux Kafka -> Spark Streaming)
#   - volumétrie   : WebHDFS (namenode:9870)
# =============================================================================
import os

import pandas as pd
import plotly.express as px
import pymongo
import requests
import streamlit as st
from streamlit_autorefresh import st_autorefresh

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongo:27017")
WEBHDFS = os.environ.get("WEBHDFS_URL", "http://namenode:9870")

st.set_page_config(page_title="Big Data Climat — Dashboard", page_icon="🌍",
                   layout="wide")

client = pymongo.MongoClient(MONGO_URI)
ghcn = client["ghcn"]
meteo = client["meteo"]


def hdfs_ls(path):
    """Listing WebHDFS -> DataFrame (path, taille, type)."""
    try:
        r = requests.get(f"{WEBHDFS}/webhdfs/v1{path}?op=LISTSTATUS",
                         timeout=15)
        r.raise_for_status()
        rows = []
        for f in r.json().get("FileStatuses", {}).get("FileStatus", []):
            rows.append({"chemin": path + "/" + f["pathSuffix"],
                         "type": "dossier" if f["type"] == "DIRECTORY" else "fichier",
                         "taille_octets": f["length"]})
        return pd.DataFrame(rows)
    except Exception as e:  # noqa: BLE001
        return pd.DataFrame([{"erreur": str(e)}])


def hdfs_count(path):
    """Compte récursivement fichiers + octets sous un répertoire HDFS."""
    total_f, total_o = 0, 0
    stack = [path]
    while stack:
        p = stack.pop()
        try:
            r = requests.get(f"{WEBHDFS}/webhdfs/v1{p}?op=LISTSTATUS",
                             timeout=20)
            for f in r.json().get("FileStatuses", {}).get("FileStatus", []):
                if f["type"] == "DIRECTORY":
                    stack.append(p + "/" + f["pathSuffix"])
                else:
                    total_f += 1
                    total_o += f["length"]
        except Exception:  # noqa: BLE001
            pass
    return total_f, total_o


def human(n):
    n = float(n)
    for u in ("o", "Ko", "Mo", "Go", "To"):
        if n < 1024 or u == "To":
            return f"{n:.2f} {u}"
        n /= 1024
    return f"{n:.2f} To"


def df(coll, db=ghcn, limit=0):
    cur = db[coll].find({})
    if limit:
        cur = cur.limit(limit)
    return pd.DataFrame(list(cur))


# ============================================================ barre latérale
st.sidebar.title("🌍 Big Data Climat")
page = st.sidebar.radio("Navigation", [
    "🏠 Vue d'ensemble",
    "📈 Climat historique (Spark batch)",
    "⚡ Météo temps réel (Kafka)",
    "🗄️ HDFS & architecture",
])
st.sidebar.markdown("---")
st.sidebar.caption(
    "NOAA GHCN-Daily (1763→2026) + Open-Meteo live\n\n"
    "HDFS · Spark · Kafka · MongoDB · Jupyter · Streamlit")

# ============================================================ 1. vue d'ens.
if page == "🏠 Vue d'ensemble":
    st.title("Architecture Big Data distribuée — Ingestion, Persistance, Traitement")
    res = df("resume")
    if not res.empty:
        r = res.iloc[0]
        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Stations GHCN", f"{int(r['nb_stations']):,}")
        c2.metric("Pays couverts", f"{int(r['nb_pays'])}")
        c3.metric("Observations (jours)", f"{int(r['nb_observations']):,}")
        c4.metric("Période", f"{int(r['annee_min'])} → {int(r['annee_max'])}")
        c5.metric("Données brutes HDFS", human(r["taille_raw_octets"]))
    st.markdown("""
    ### Schéma de l'architecture
    ```text
    NOAA GHCN-Daily ──(init.sh, conteneur Docker)──▶ volume raw-data ──▶ HDFS /raw  (fichiers bruts .dly, > 2,3 Go)
    Open-Meteo API ──(producteur Python)──────────▶ Kafka topic `meteo-live` (temps réel)
    HDFS /raw ──▶ Spark BATCH (spark-submit) ──▶ HDFS /results (Parquet + CSV) + MongoDB `ghcn.*`
    Kafka ──────▶ Spark STREAMING ──────────────▶ MongoDB `meteo.*` + HDFS /streaming
    MongoDB ────▶ Dashboard Streamlit (ce site) + mongo-express
    HDFS ───────▶ Jupyter (PySpark, notebooks d'analyse)
    ```
    """)
    st.subheader("Services exposés")
    st.dataframe(pd.DataFrame([
        ["Dashboard Streamlit", "http://localhost:8501", "ce site"],
        ["HDFS NameNode UI / WebHDFS", "http://localhost:9870", "stockage distribué brut"],
        ["Spark Master UI", "http://localhost:8080", "cluster de traitement"],
        ["Jupyter (PySpark)", "http://localhost:8888  (token: bigdata)", "notebooks d'analyse"],
        ["mongo-express", "http://localhost:8081", "explorateur MongoDB"],
        ["Kafka", "localhost:9092", "broker temps réel (topic meteo-live)"],
        ["MongoDB", "localhost:27017", "persistance agrégats + live"],
    ], columns=["Service", "URL", "Rôle"]), use_container_width=True)

# ================================================== 2. climat historique
elif page == "📈 Climat historique (Spark batch)":
    st.title("📈 Analyse climatique historique — NOAA GHCN-Daily (traité par Spark)")
    st.caption("Agrégats produits par le job Spark batch (HDFS → Parquet/CSV → MongoDB `ghcn`)")

    tab1, tab2, tab3, tab4 = st.tabs(
        ["Tendance mondiale", "Classement des pays", "Records & extrêmes", "Saisonnalité"])

    with tab1:
        ann = df("temp_annuelle_pays")
        if ann.empty:
            st.warning("Le job batch n'a pas encore tourné (ou Mongo est vide).")
        else:
            monde = (ann.groupby("year", group_keys=False)
                     .apply(lambda d: pd.Series({
                         "tmax": (d["tmax_moy"] * d["nb_stations"]).sum() / d["nb_stations"].sum(),
                         "tmin": (d["tmin_moy"] * d["nb_stations"]).sum() / d["nb_stations"].sum()}))
                     .reset_index())
            fig = px.line(monde, x="year", y=["tmax", "tmin"],
                          labels={"value": "Température (°C)", "year": "Année"},
                          title="Température moyenne mondiale par année "
                                "(moyenne pondérée des stations GHCN)")
            st.plotly_chart(fig, use_container_width=True)
            dec = monde.copy()
            dec["decennie"] = (dec["year"] // 10) * 10
            dmoy = dec.groupby("decennie")[["tmax", "tmin"]].mean().reset_index()
            fig2 = px.bar(dmoy, x="decennie", y="tmax",
                          title="Température max moyenne par décennie (°C)")
            st.plotly_chart(fig2, use_container_width=True)

    with tab2:
        tp = df("tendance_pays").dropna(subset=["pente_tmax_decennie"])
        tp = tp.sort_values("pente_tmax_decennie", ascending=False)
        top = tp.head(20)
        fig = px.bar(top, x="pente_tmax_decennie", y="country_name",
                     orientation="h", color="pente_tmax_decennie",
                     labels={"pente_tmax_decennie": "Réchauffement (°C / décennie)",
                             "country_name": "Pays"},
                     title="Top 20 des pays qui se réchauffent le plus "
                           "(pente TMAX, régression linéaire Spark)")
        fig.update_layout(yaxis={"categoryorder": "total ascending"})
        st.plotly_chart(fig, use_container_width=True)

        ts = df("tendance_station").dropna(subset=["lat", "lon", "pente_tmax_decennie"])
        ts = ts[ts["pente_tmax_decennie"].between(-5, 5)]
        fig = px.scatter_geo(ts, lat="lat", lon="lon", color="pente_tmax_decennie",
                             size=[3] * len(ts), hover_name="name",
                             hover_data={"country": True, "pente_tmax_decennie": ":.3f"},
                             color_continuous_scale="RdBu_r",
                             labels={"pente_tmax_decennie": "°C/décennie"},
                             title="Tendance des températures par station "
                                   f"({len(ts):,} stations)")
        fig.update_geos(projection_type="natural earth")
        fig.update_layout(height=600)
        st.plotly_chart(fig, use_container_width=True)

    with tab3:
        rec = df("records_station").sort_values("tmax_record", ascending=False)
        st.subheader("🥵 Records de chaleur (TMAX)")
        st.dataframe(rec.head(20)[["station", "country", "name", "tmax_record",
                                   "date_tmax_record", "lat", "lon"]],
                     use_container_width=True)
        st.subheader("🥶 Records de froid (TMIN)")
        st.dataframe(rec.sort_values("tmin_record").head(20)
                     [["station", "country", "name", "tmin_record",
                       "date_tmin_record", "lat", "lon"]],
                     use_container_width=True)
        je = df("jours_extremes")
        if not je.empty:
            je["decennie"] = (je["year"] // 10) * 10
            agg = je.groupby("decennie")[["jours_tmax_ge_35", "jours_tmin_le_m20",
                                          "jours_pluie_ge_50mm"]].sum().reset_index()
            fig = px.bar(agg, x="decennie",
                         y=["jours_tmax_ge_35", "jours_tmin_le_m20", "jours_pluie_ge_50mm"],
                         barmode="group",
                         labels={"value": "nb jours", "decennie": "Décennie"},
                         title="Jours extrêmes cumulés par décennie (toutes stations)")
            st.plotly_chart(fig, use_container_width=True)

    with tab4:
        sa = df("saisonnalite_pays")
        if not sa.empty:
            pays = sorted(sa["country"].unique())
            choix = st.selectbox("Pays", pays, index=pays.index("FR") if "FR" in pays else 0)
            d = sa[sa["country"] == choix]
            fig = px.line(d, x="month", y=["TMAX", "TMIN"],
                          title=f"Cycle saisonnier des températures — {choix} (°C)",
                          labels={"value": "°C", "month": "Mois"})
            st.plotly_chart(fig, use_container_width=True)
            pr = df("precip_annuelle_pays")
            pr = pr[pr["country"] == choix]
            fig = px.area(pr, x="year", y="prcp_moy_mm",
                          title=f"Précipitations moyennes annuelles — {choix} (mm)",
                          labels={"prcp_moy_mm": "mm", "year": "Année"})
            st.plotly_chart(fig, use_container_width=True)

# ================================================== 3. temps réel Kafka
elif page == "⚡ Météo temps réel (Kafka)":
    st_autorefresh(interval=30000, key="live_refresh")
    st.title("⚡ Météo en temps réel — Kafka `meteo-live` → Spark Streaming → MongoDB")
    st.caption("Le producteur interroge Open-Meteo toutes les 60 s pour 60 villes ; "
               "Spark Streaming consomme le topic et écrit dans MongoDB + HDFS.")

    lv = df("live_ville", db=meteo)
    if lv.empty:
        st.info("Aucun événement reçu pour l'instant — le flux démarre avec le conteneur `producer`.")
    else:
        lv = lv.sort_values("ingest_time").drop_duplicates("ville", keep="last")
        c1, c2, c3 = st.columns(3)
        c1.metric("Villes alimentées", len(lv))
        c2.metric("Température moyenne mondiale (villes suivies)",
                  f"{lv['temperature'].mean():.1f} °C")
        c3.metric("Dernière ingestion", str(lv["ingest_time"].max())[:19])

        fig = px.scatter_geo(lv, lat="lat", lon="lon", color="temperature",
                             hover_name="ville",
                             hover_data={"pays": True, "meteo": True,
                                         "temperature": ":.1f", "windspeed": ":.1f"},
                             color_continuous_scale="RdYlBu_r", size=[8] * len(lv),
                             labels={"temperature": "°C"},
                             title="Températures actuelles des villes suivies (Open-Meteo via Kafka)")
        fig.update_geos(projection_type="natural earth")
        fig.update_layout(height=550)
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("🌡️ Températures par ville")
        st.dataframe(lv.sort_values("temperature", ascending=False)
                     [["ville", "pays", "temperature", "meteo", "humidity",
                       "windspeed", "pressure", "ts"]],
                     use_container_width=True)

        lw = df("live_window", db=meteo)
        if not lw.empty:
            lw["fenetre_debut"] = pd.to_datetime(lw["fenetre_debut"])
            ville = st.selectbox("Évolution (fenêtres 10 min)", sorted(lw["ville"].unique()))
            d = lw[lw["ville"] == ville].sort_values("fenetre_debut")
            fig = px.line(d, x="fenetre_debut", y=["temp_moy", "temp_min", "temp_max"],
                          title=f"Fenêtres glissantes 10 min — {ville} (°C)",
                          labels={"value": "°C", "fenetre_debut": "fenêtre"})
            st.plotly_chart(fig, use_container_width=True)

# ================================================== 4. HDFS & architecture
elif page == "🗄️ HDFS & architecture":
    st.title("🗄️ Stockage distribué HDFS & pipeline")
    c1, c2, c3 = st.columns(3)
    with st.spinner("Lecture de HDFS via WebHDFS..."):
        f_raw, o_raw = hdfs_count("/raw")
        f_res, o_res = hdfs_count("/results")
        f_str, o_str = hdfs_count("/streaming")
    c1.metric("Fichiers bruts /raw", f"{f_raw:,}", human(o_raw))
    c2.metric("Fichiers résultats /results", f"{f_res:,}", human(o_res))
    c3.metric("Fichiers streaming /streaming", f"{f_str:,}", human(o_str))

    st.subheader("Zone brute /raw (fichiers tels que téléchargés par init.sh)")
    st.dataframe(hdfs_ls("/raw"), use_container_width=True)
    st.subheader("Métadonnées /raw/meta")
    st.dataframe(hdfs_ls("/raw/meta"), use_container_width=True)
    st.subheader("Résultats /results")
    st.dataframe(hdfs_ls("/results"), use_container_width=True)

    st.subheader("Interfaces du cluster")
    st.markdown("""
    | Service | URL | Rôle |
    |---|---|---|
    | NameNode UI (HDFS) | http://localhost:9870 | blocs, réplication, arborescence |
    | Spark Master UI | http://localhost:8080 | jobs, workers, executors |
    | Jupyter | http://localhost:8888 (token `bigdata`) | notebooks PySpark sur le cluster |
    | mongo-express | http://localhost:8081 | collections `ghcn.*` et `meteo.*` |
    | Kafka | localhost:9092 | topic `meteo-live` (3 partitions) |
    """)

st.sidebar.markdown("---")
st.sidebar.caption("Projet Big Data — Groupe (voir members.md)")
