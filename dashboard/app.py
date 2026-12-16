# =============================================================================
# Dashboard Streamlit — projet Big Data Climat
#   - partie batch : MongoDB db `ghcn` (agrégats produits par le job Spark)
#   - temps réel   : MongoDB db `meteo` (flux Kafka -> Spark Streaming)
#   - énergie      : MongoDB db `energie` (éCO2mix × météo France + modèle ML)
#   - volumétrie   : WebHDFS (namenode:9870)
# =============================================================================
import os

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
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
energie = client["energie"]

JOURS = {1: "lundi", 2: "mardi", 3: "mercredi", 4: "jeudi", 5: "vendredi",
         6: "samedi", 7: "dimanche"}
MOIS = {1: "janvier", 2: "février", 3: "mars", 4: "avril", 5: "mai", 6: "juin",
        7: "juillet", 8: "août", 9: "septembre", 10: "octobre", 11: "novembre",
        12: "décembre"}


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
    "🔌 Météo × Énergie (France)",
    "🗄️ HDFS & architecture",
])
st.sidebar.markdown("---")
st.sidebar.caption(
    "NOAA GHCN-Daily (1763→2026) + Open-Meteo live\n\n"
    "RTE éCO2mix national (data.gouv.fr, 2012→)\n\n"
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

# ================================================== 4. météo × énergie
elif page == "🔌 Météo × Énergie (France)":
    st.title("🔌 Météo × consommation électrique — France")
    st.caption("RTE éCO2mix national consolidé/définitif (data.gouv.fr) joint par Spark "
               "aux températures journalières des stations GHCN de France métropolitaine. "
               "Agrégats : MongoDB `energie` · couche gold : HDFS "
               "`/results/parquet/energie_meteo_jour`.")

    j = df("energie_meteo_jour", db=energie)
    if j.empty:
        st.warning("Les jobs `energie_batch.py` / `energie_ml.py` n'ont pas encore tourné "
                   "(ils se lancent après le batch GHCN dans `spark-batch`).")
        st.stop()
    j["date"] = pd.to_datetime(j["date"])
    j = j.sort_values("date")

    cg = df("energie_correlation_globale", db=energie)
    th = df("energie_thermosensibilite", db=energie)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Jours appariés météo × énergie", f"{len(j):,}")
    c2.metric("Période", f"{j['date'].min():%Y} → {j['date'].max():%Y}")
    if not cg.empty:
        c3.metric("Corrélation conso ↔ température",
                  f"{cg.iloc[0]['corr_tmoy']:.2f}",
                  help="Coefficient de Pearson (Spark F.corr) sur toute la période")
    if not th.empty:
        c4.metric("Thermosensibilité hivernale",
                  f"{abs(th['pente_mw_par_degre'].median()):,.0f} MW / °C",
                  help="Pente médiane conso = f(T) des jours ouvrés à T < 15 °C : "
                       "chaque degré en moins ajoute ≈ cette puissance appelée")

    t1, t2, t3, t4, t5 = st.tabs(["Corrélation", "Thermosensibilité",
                                  "Séries temporelles", "Mix & CO₂",
                                  "🤖 Modèle IA & simulateur"])

    # ---------------------------------------------------- corrélation
    with t1:
        couleur = st.radio("Colorer par", ["saison", "jour_semaine", "annee"],
                           horizontal=True)
        d = j.copy()
        if couleur == "jour_semaine":
            d["jour_semaine"] = d["jour_semaine"].map(JOURS)
        d["annee"] = d["annee"].astype(str)
        fig = px.scatter(d, x="tmoy", y="conso_moy_mw", color=couleur,
                         opacity=0.55, hover_data={"date": "|%d/%m/%Y"},
                         labels={"tmoy": "Température moyenne France (°C)",
                                 "conso_moy_mw": "Consommation moyenne (MW)"},
                         title="Consommation électrique journalière en fonction "
                               "de la température (1 point = 1 jour)")
        st.plotly_chart(fig, use_container_width=True)
        st.caption("Forme en « crosse de hockey » : forte hausse de la consommation "
                   "par temps froid (chauffage électrique), légère remontée au-delà "
                   "de ~24 °C (climatisation).")

        cs = df("energie_correlation_saison", db=energie)
        cm = df("energie_correlation_mois", db=energie)
        col_a, col_b = st.columns(2)
        if not cs.empty:
            m = cs.set_index("saison")[["corr_tmoy", "corr_tmin", "corr_tmax",
                                         "corr_prcp_mm", "corr_dju_chauffage",
                                         "corr_dju_clim"]]
            fig = px.imshow(m.T, text_auto=".2f", color_continuous_scale="RdBu_r",
                            zmin=-1, zmax=1, aspect="auto",
                            title="Corrélation (Pearson) conso ↔ variables météo, par saison")
            col_a.plotly_chart(fig, use_container_width=True)
        if not cm.empty:
            cm = cm.sort_values("mois")
            cm["mois_nom"] = cm["mois"].map(MOIS)
            fig = px.bar(cm, x="mois_nom", y="corr_tmoy", color="corr_tmoy",
                         color_continuous_scale="RdBu_r", range_color=[-1, 1],
                         labels={"corr_tmoy": "corrélation", "mois_nom": "Mois"},
                         title="Corrélation conso ↔ température, mois par mois")
            col_b.plotly_chart(fig, use_container_width=True)

    # ----------------------------------------------- thermosensibilité
    with t2:
        pt = df("energie_par_temperature", db=energie).sort_values("classe_tmoy")
        pt = pt[pt["nb_jours"] >= 5]
        fig = px.line(pt, x="classe_tmoy",
                      y=["conso_moy_mw_ouvre", "conso_moy_mw_weekend"], markers=True,
                      labels={"classe_tmoy": "Température moyenne (classe de 1 °C)",
                              "value": "Consommation moyenne (MW)", "variable": ""},
                      title="Courbe de thermosensibilité : consommation moyenne "
                            "par degré (jours ouvrés vs week-end)")
        st.plotly_chart(fig, use_container_width=True)
        if not th.empty:
            th = th.sort_values("annee")
            th["pente_abs"] = th["pente_mw_par_degre"].abs()
            fig = px.bar(th, x="annee", y="pente_abs",
                         labels={"pente_abs": "MW supplémentaires par °C en moins",
                                 "annee": "Année"},
                         title="Gradient d'hiver par année (jours ouvrés, T < 15 °C) — "
                               "régression linéaire Spark")
            st.plotly_chart(fig, use_container_width=True)

    # ------------------------------------------------ séries temporelles
    with t3:
        annees = sorted(j["annee"].unique())
        sel = st.select_slider("Période", options=annees,
                               value=(annees[max(0, len(annees) - 3)], annees[-1]))
        d = j[(j["annee"] >= sel[0]) & (j["annee"] <= sel[1])]
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=d["date"], y=d["conso_moy_mw"] / 1000,
                                 name="Consommation (GW)", line=dict(color="#1f77b4")))
        fig.add_trace(go.Scatter(x=d["date"], y=d["tmoy"], name="Température (°C)",
                                 yaxis="y2", line=dict(color="#d62728")))
        fig.update_layout(title="Consommation et température journalières",
                          yaxis=dict(title="GW"),
                          yaxis2=dict(title="°C", overlaying="y", side="right",
                                      autorange="reversed"),
                          legend=dict(orientation="h"), height=480)
        st.plotly_chart(fig, use_container_width=True)
        st.caption("Axe des températures inversé : les deux courbes se superposent "
                   "quand le froid fait monter la consommation.")

        mens = df("energie_mensuelle", db=energie)
        if not mens.empty:
            mens["periode"] = pd.to_datetime(dict(year=mens["annee"],
                                                  month=mens["mois"], day=1))
            mens = mens.sort_values("periode")
            fig = px.scatter(mens, x="dju_chauffage", y="conso_gwh", color="annee",
                             hover_data={"periode": "|%m/%Y"},
                             labels={"dju_chauffage": "Degrés-jours de chauffage (mois)",
                                     "conso_gwh": "Consommation du mois (GWh)"},
                             title="Consommation mensuelle vs degrés-jours de chauffage")
            st.plotly_chart(fig, use_container_width=True)

        rp = df("energie_records_pointe", db=energie)
        if not rp.empty:
            st.subheader("⚡ Jours de pointe record")
            rp["jour_semaine"] = rp["jour_semaine"].map(JOURS)
            st.dataframe(rp.sort_values("conso_pointe_mw", ascending=False)
                         [["date", "conso_pointe_mw", "conso_moy_mw", "tmoy", "tmin",
                           "jour_semaine"]].head(15), use_container_width=True)

    # ------------------------------------------------------- mix & CO2
    with t4:
        mens = df("energie_mensuelle", db=energie)
        if not mens.empty:
            mens["periode"] = pd.to_datetime(dict(year=mens["annee"],
                                                  month=mens["mois"], day=1))
            mens = mens.sort_values("periode")
            fig = px.area(mens, x="periode",
                          y=["nucleaire_moy_mw", "hydraulique_moy_mw", "eolien_moy_mw",
                             "solaire_moy_mw", "gaz_moy_mw"],
                          labels={"value": "Puissance moyenne (MW)", "periode": "",
                                  "variable": "Filière"},
                          title="Mix de production mensuel")
            st.plotly_chart(fig, use_container_width=True)
        fig = px.scatter(j, x="tmoy", y="taux_co2_g_kwh", color="saison", opacity=0.5,
                         labels={"tmoy": "Température moyenne (°C)",
                                 "taux_co2_g_kwh": "Intensité CO₂ (g/kWh)"},
                         title="Intensité carbone de l'électricité selon la température")
        st.plotly_chart(fig, use_container_width=True)
        col_a, col_b = st.columns(2)
        col_a.plotly_chart(px.scatter(
            j, x="tmax", y="solaire_moy_mw", color="saison", opacity=0.5,
            title="Production solaire vs température max",
            labels={"tmax": "Tmax (°C)", "solaire_moy_mw": "Solaire (MW)"}),
            use_container_width=True)
        col_b.plotly_chart(px.scatter(
            j, x="tmoy", y="eolien_moy_mw", color="saison", opacity=0.5,
            title="Production éolienne vs température",
            labels={"tmoy": "Tmoy (°C)", "eolien_moy_mw": "Éolien (MW)"}),
            use_container_width=True)

    # ---------------------------------------------- modèle IA & simulateur
    with t5:
        met = df("ml_metriques", db=energie)
        if met.empty:
            st.info("Le job `energie_ml.py` (Spark MLlib) n'a pas encore tourné.")
            st.stop()
        st.markdown("Modèles entraînés avec **Spark MLlib** sur nos données "
                    "(météo GHCN France × éCO2mix). Validation **temporelle** : "
                    "les 365 derniers jours ne sont jamais vus à l'entraînement.")
        st.dataframe(met[["modele", "rmse_mw", "mae_mw", "mape_pct", "r2",
                          "nb_jours_test"]].round(3), use_container_width=True)

        pr = df("ml_predictions", db=energie)
        if not pr.empty:
            pr["date"] = pd.to_datetime(pr["date"])
            pr = pr.sort_values("date")
            fig = px.line(pr, x="date",
                          y=["conso_reelle_mw", "conso_predite_gbt_mw",
                             "conso_predite_lin_mw"],
                          labels={"value": "MW", "date": "", "variable": ""},
                          title="Période de test : consommation réelle vs prédite")
            st.plotly_chart(fig, use_container_width=True)
        imp = df("ml_importance", db=energie)
        if not imp.empty:
            fig = px.bar(imp.sort_values("importance"), x="importance", y="variable",
                         orientation="h", title="Importance des variables (GBT)")
            st.plotly_chart(fig, use_container_width=True)

        st.subheader("🎛️ Simulateur : quelle consommation pour quelle météo ?")
        sim = df("ml_simulateur", db=energie)
        if not sim.empty:
            a, b, c = st.columns(3)
            t_choix = a.slider("Température moyenne simulée (°C)", -10, 35, 5)
            m_choix = b.selectbox("Mois", list(MOIS), format_func=MOIS.get, index=0)
            j_choix = c.selectbox("Jour", list(JOURS), format_func=JOURS.get, index=1)
            ligne = sim[(sim["tmoy"] == t_choix) & (sim["mois"] == m_choix)
                        & (sim["jour_semaine"] == j_choix)]
            if not ligne.empty:
                p = float(ligne.iloc[0]["conso_predite_mw"])
                st.metric("Consommation prédite", f"{p/1000:,.1f} GW",
                          help=f"≈ {p*24/1000:,.0f} GWh sur la journée")
            courbe = sim[(sim["mois"] == m_choix) & (sim["jour_semaine"] == j_choix)]
            fig = px.line(courbe.sort_values("tmoy"), x="tmoy", y="conso_predite_mw",
                          labels={"tmoy": "Température (°C)",
                                  "conso_predite_mw": "Consommation prédite (MW)"},
                          title=f"Réponse du modèle — {JOURS[j_choix]} de {MOIS[m_choix]}")
            fig.add_vline(x=t_choix, line_dash="dash")
            st.plotly_chart(fig, use_container_width=True)

        st.subheader("🌡️ Scénario : et si l'année avait été plus chaude / plus froide ?")
        sc = df("ml_scenarios", db=energie)
        if not sc.empty:
            sc["date"] = pd.to_datetime(sc["date"])
            an = int(sc["annee_reference"].iloc[0])
            dt = st.select_slider("Décalage de température ΔT (°C)",
                                  options=sorted(sc["delta_t"].unique()), value=0.0)
            base = sc[sc["delta_t"] == 0.0].sort_values("date")
            cur = sc[sc["delta_t"] == dt].sort_values("date")
            tot = sc.groupby("delta_t")["conso_predite_mw"].sum() * 24 / 1e6
            e0, e1 = tot.get(0.0, np.nan), tot.get(dt, np.nan)
            k1, k2 = st.columns(2)
            k1.metric(f"Consommation annuelle prédite ({an}, ΔT = {dt:+.1f} °C)",
                      f"{e1:,.1f} TWh", f"{e1 - e0:+,.1f} TWh vs météo réelle",
                      delta_color="inverse")
            k2.metric(f"Consommation réelle {an}",
                      f"{base['conso_reelle_mw'].sum()*24/1e6:,.1f} TWh")
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=base["date"], y=base["conso_reelle_mw"],
                                     name="réelle", line=dict(color="grey")))
            fig.add_trace(go.Scatter(x=cur["date"], y=cur["conso_predite_mw"],
                                     name=f"simulée ΔT={dt:+.1f} °C"))
            fig.update_layout(title=f"Année {an} rejouée avec une météo décalée",
                              yaxis_title="MW", legend=dict(orientation="h"))
            st.plotly_chart(fig, use_container_width=True)
            fig = px.line(tot.reset_index(), x="delta_t", y="conso_predite_mw",
                          markers=True,
                          labels={"delta_t": "ΔT (°C)",
                                  "conso_predite_mw": "Consommation annuelle (TWh)"},
                          title="Sensibilité de la consommation annuelle au ΔT")
            st.plotly_chart(fig, use_container_width=True)

# ================================================== 5. HDFS & architecture
elif page == "🗄️ HDFS & architecture":
    st.title("🗄️ Stockage distribué HDFS & pipeline")
    c1, c2, c3, c4 = st.columns(4)
    with st.spinner("Lecture de HDFS via WebHDFS..."):
        f_raw, o_raw = hdfs_count("/raw")
        f_res, o_res = hdfs_count("/results")
        f_str, o_str = hdfs_count("/streaming")
        f_eng, o_eng = hdfs_count("/raw/energie")
    c1.metric("Fichiers bruts /raw", f"{f_raw:,}", human(o_raw))
    c2.metric("Fichiers résultats /results", f"{f_res:,}", human(o_res))
    c3.metric("Fichiers streaming /streaming", f"{f_str:,}", human(o_str))
    c4.metric("Énergie brute /raw/energie", f"{f_eng:,}", human(o_eng))

    st.subheader("Zone brute /raw (fichiers tels que téléchargés par init.sh)")
    st.dataframe(hdfs_ls("/raw"), use_container_width=True)
    st.subheader("Métadonnées /raw/meta")
    st.dataframe(hdfs_ls("/raw/meta"), use_container_width=True)
    st.subheader("Énergie /raw/energie (CSV éCO2mix brut)")
    st.dataframe(hdfs_ls("/raw/energie"), use_container_width=True)
    st.subheader("Résultats /results")
    st.dataframe(hdfs_ls("/results"), use_container_width=True)

    st.subheader("Interfaces du cluster")
    st.markdown("""
    | Service | URL | Rôle |
    |---|---|---|
    | NameNode UI (HDFS) | http://localhost:9870 | blocs, réplication, arborescence |
    | Spark Master UI | http://localhost:8080 | jobs, workers, executors |
    | Jupyter | http://localhost:8888 (token `bigdata`) | notebooks PySpark sur le cluster |
    | mongo-express | http://localhost:8081 | collections `ghcn.*`, `meteo.*` et `energie.*` |
    | Kafka | localhost:9092 | topic `meteo-live` (3 partitions) |
    """)

st.sidebar.markdown("---")
st.sidebar.caption("Projet Big Data — Groupe (voir members.md)")
