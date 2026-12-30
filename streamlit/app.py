"""
Dashboard F1 — Streamlit
Lit les donnees F1 depuis des fichiers Parquet locaux (data/).
Aucune base de donnees requise : deployable tel quel sur Streamlit Cloud.
Source des donnees : API Jolpica (compatible Ergast). Voir scripts/build_dataset.py.
"""

from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

# ── Configuration page ─────────────────────────────────────────
st.set_page_config(
    page_title="F1 Data Pipeline — Portfolio",
    page_icon="🏎️",
    layout="wide",
    initial_sidebar_state="expanded",
)

DATA_DIR = Path(__file__).resolve().parent.parent / "data"


# ── Chargement des donnees (cache) ─────────────────────────────
@st.cache_data(ttl=600)
def load_table(name: str) -> pd.DataFrame:
    """Charge un fichier Parquet du dossier data/. DataFrame vide si absent."""
    path = DATA_DIR / f"{name}.parquet"
    if not path.exists():
        return pd.DataFrame()
    return pd.read_parquet(path)


def data_missing_message() -> None:
    st.warning(
        "Aucune donnee trouvee dans `data/`. "
        "Lance d'abord le script d'ingestion :\n\n"
        "```\npython scripts/build_dataset.py\n```"
    )


# ── Agregations analytiques (equivalent des vues SQL) ──────────
@st.cache_data(ttl=600)
def driver_standings(year: int) -> pd.DataFrame:
    df = load_table("race_results")
    if df.empty:
        return df
    df = df[df["year"] == year]
    standings = (
        df.groupby("driver_id")
        .agg(
            driver_name=("driver_name", "first"),
            team=("team", "last"),
            total_points=("points", "sum"),
            wins=("is_winner", "sum"),
            points_finishes=("is_points_finish", "sum"),
        )
        .reset_index()
        .sort_values("total_points", ascending=False)
    )
    standings.insert(0, "championship_rank", range(1, len(standings) + 1))
    return standings


@st.cache_data(ttl=600)
def pit_strategy(year: int, gp_name: str) -> pd.DataFrame:
    df = load_table("pit_stops")
    if df.empty:
        return df
    df = df[(df["year"] == year) & (df["gp_name"] == gp_name)].copy()
    # Ergast renvoie parfois des durees aberrantes (drive-through, anomalies).
    valid = df["pit_duration_sec"].between(1, 120)
    df_valid = df[valid]
    strategy = (
        df.groupby("driver_id")
        .agg(total_stops=("stop_number", "max"))
        .reset_index()
    )
    durations = (
        df_valid.groupby("driver_id")
        .agg(
            avg_pit_duration_sec=("pit_duration_sec", "mean"),
            fastest_pit_sec=("pit_duration_sec", "min"),
        )
        .reset_index()
    )
    strategy = strategy.merge(durations, on="driver_id", how="left")
    strategy["avg_pit_duration_sec"] = strategy["avg_pit_duration_sec"].round(2)
    strategy["fastest_pit_sec"] = strategy["fastest_pit_sec"].round(2)
    return strategy.sort_values(["total_stops", "avg_pit_duration_sec"])


# ── Sidebar ───────────────────────────────────────────────────
st.sidebar.title("🏎️ F1 Data Pipeline")
st.sidebar.markdown("_Portfolio Data Engineering_")

results = load_table("race_results")
selected_year = None
if not results.empty:
    seasons = sorted(results["year"].unique(), reverse=True)
    selected_year = st.sidebar.selectbox("Saison", seasons, index=0)
else:
    st.sidebar.warning("Aucune saison chargee.")

page = st.sidebar.radio(
    "Navigation",
    ["Classement pilotes", "Stratégies pit stops", "Comparaison pilotes", "Pipeline info"],
)


# ── Page 1 : Classement pilotes ───────────────────────────────
if page == "Classement pilotes":
    st.title(f"🏆 Classement Pilotes {selected_year or ''}")

    if selected_year is None:
        data_missing_message()
        st.stop()

    standings = driver_standings(selected_year)
    if standings.empty:
        st.warning("Aucune donnee disponible pour cette saison.")
    else:
        col1, col2, col3 = st.columns(3)
        col1.metric("Champion", standings.iloc[0]["driver_name"])
        col2.metric("Points max", int(standings.iloc[0]["total_points"]))
        col3.metric("Victoires", int(standings.iloc[0]["wins"]))

        fig = px.bar(
            standings.head(10),
            x="driver_name", y="total_points",
            color="wins",
            color_continuous_scale="Reds",
            title=f"Top 10 pilotes — Championnat {selected_year}",
            labels={"driver_name": "Pilote", "total_points": "Points", "wins": "Victoires"},
        )
        fig.update_layout(showlegend=False)
        st.plotly_chart(fig, use_container_width=True)

        st.dataframe(
            standings[["championship_rank", "driver_name", "team", "total_points", "wins", "points_finishes"]]
            .rename(columns={
                "championship_rank": "#",
                "driver_name": "Pilote",
                "team": "Écurie",
                "total_points": "Points",
                "wins": "Victoires",
                "points_finishes": "Arrivées dans les points",
            }),
            hide_index=True,
            use_container_width=True,
        )


# ── Page 2 : Stratégies pit stops ────────────────────────────
elif page == "Stratégies pit stops":
    st.title(f"🔧 Stratégies Pit Stops {selected_year or ''}")

    if selected_year is None:
        data_missing_message()
        st.stop()

    pits = load_table("pit_stops")
    pits_year = pits[pits["year"] == selected_year] if not pits.empty else pits
    if pits_year.empty:
        st.warning("Pas de données pit stops disponibles pour cette saison.")
        st.stop()

    gp_list = sorted(pits_year["gp_name"].unique())
    selected_gp = st.selectbox("Grand Prix", gp_list)
    strategy = pit_strategy(selected_year, selected_gp)

    if strategy.empty:
        st.warning("Aucune donnée pit stop pour ce Grand Prix.")
        st.stop()

    col1, col2 = st.columns(2)
    with col1:
        st.subheader("Durée moyenne des arrêts")
        fig = px.bar(
            strategy.dropna(subset=["avg_pit_duration_sec"]).head(20),
            x="driver_id", y="avg_pit_duration_sec",
            color="total_stops",
            title="Durée pit stop par pilote (secondes)",
            labels={"driver_id": "Pilote", "avg_pit_duration_sec": "Durée moy. (s)", "total_stops": "Arrêts"},
            color_continuous_scale="Blues",
        )
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Détail par pilote")
        st.dataframe(
            strategy[["driver_id", "total_stops", "avg_pit_duration_sec", "fastest_pit_sec"]]
            .rename(columns={
                "driver_id": "Pilote",
                "total_stops": "Arrêts",
                "avg_pit_duration_sec": "Durée moy. (s)",
                "fastest_pit_sec": "Meilleur arrêt (s)",
            }),
            hide_index=True,
            use_container_width=True,
        )


# ── Page 3 : Comparaison pilotes ─────────────────────────────
elif page == "Comparaison pilotes":
    st.title(f"📊 Comparaison Pilotes {selected_year or ''}")

    if selected_year is None:
        data_missing_message()
        st.stop()

    df_year = results[results["year"] == selected_year]
    all_drivers = sorted(df_year["driver_id"].unique())
    if not all_drivers:
        st.warning("Aucune donnée pilote pour cette saison.")
        st.stop()

    col1, col2 = st.columns(2)
    driver1 = col1.selectbox("Pilote A", all_drivers, index=0)
    driver2 = col2.selectbox("Pilote B", all_drivers, index=min(1, len(all_drivers) - 1))

    if driver1 == driver2:
        st.warning("Sélectionne deux pilotes différents.")
        st.stop()

    df = df_year[df_year["driver_id"].isin([driver1, driver2])].sort_values("round")

    fig = px.line(
        df, x="round", y="points",
        color="driver_id",
        markers=True,
        title=f"Points par GP — {driver1} vs {driver2}",
        labels={"round": "GP #", "points": "Points", "driver_id": "Pilote"},
        color_discrete_sequence=["#E10600", "#1E41FF"],
    )
    st.plotly_chart(fig, use_container_width=True)

    stats = (
        df.groupby("driver_id").agg(
            avg_position=("position", "mean"),
            total_points=("points", "sum"),
            wins=("is_winner", "sum"),
            podiums=("position", lambda x: (x <= 3).sum()),
        )
        .reset_index()
    )
    stats["avg_position"] = stats["avg_position"].round(1)
    st.dataframe(
        stats.rename(columns={
            "driver_id": "Pilote",
            "avg_position": "Position moy.",
            "total_points": "Points",
            "wins": "Victoires",
            "podiums": "Podiums",
        }),
        hide_index=True,
        use_container_width=True,
    )


# ── Page 4 : Info pipeline ────────────────────────────────────
elif page == "Pipeline info":
    st.title("🔧 Informations Pipeline")

    pits = load_table("pit_stops")
    if results.empty:
        data_missing_message()
        st.stop()

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Résultats courses", len(results))
    c2.metric("Pit stops", len(pits))
    c3.metric("Pilotes", results["driver_id"].nunique())
    c4.metric("Grands Prix", results.groupby("year")["round"].nunique().sum())

    st.markdown("---")
    st.subheader("Stack technique")
    stack = {
        "Ingestion": "API Jolpica (Ergast) → Parquet",
        "Traitement": "pandas (agrégations analytiques)",
        "Stockage": "Parquet (data/)",
        "Visualisation": "Streamlit + Plotly",
        "Déploiement": "Streamlit Community Cloud",
    }
    for layer, tech in stack.items():
        st.markdown(f"**{layer}** — `{tech}`")

    st.caption(
        "Pipeline batch complet (Kafka → Spark → Airflow → PostgreSQL) disponible "
        "via Docker Compose pour l'exécution locale ; le dashboard déployé lit un "
        "instantané Parquet pour rester autonome."
    )
