"""
Dashboard News Big Data Platform - Streamlit
4 onglets : Overview / Tendances / Qualité / Gouvernance
"""
import os
import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text

st.set_page_config(page_title="News Big Data Platform", page_icon="📰", layout="wide")

DSN = os.environ.get("POSTGRES_DSN", "postgresql://news:news123@postgres:5432/newsdwh")
engine = create_engine(DSN, pool_pre_ping=True)


@st.cache_data(ttl=60)
def q(sql: str) -> pd.DataFrame:
    try:
        return pd.read_sql(text(sql), engine)
    except Exception as e:
        st.warning(f"Requête échouée (table peut-être pas encore créée) : {e}")
        return pd.DataFrame()


st.title("📰 Plateforme Big Data - Tendances Médiatiques")
st.caption("EMSI Casablanca · Filière IADATA · 2025/2026")

tab1, tab2, tab3, tab4 = st.tabs(
    ["📊 Vue d'ensemble", "🔥 Tendances & Mots-clés", "✅ Qualité", "📚 Gouvernance"]
)

# ===================== TAB 1 — OVERVIEW =====================
with tab1:
    col1, col2, col3, col4 = st.columns(4)

    df_total = q("SELECT COUNT(*) AS n FROM gold_dim_articles")
    total = int(df_total["n"][0]) if not df_total.empty else 0
    col1.metric("Articles totaux", f"{total:,}")

    df_today = q("""
        SELECT COUNT(*) AS n FROM gold_dim_articles
        WHERE dt = CURRENT_DATE
    """)
    col2.metric("Articles aujourd'hui", int(df_today["n"][0]) if not df_today.empty else 0)

    df_src = q("SELECT COUNT(DISTINCT source) AS n FROM gold_dim_articles")
    col3.metric("Sources actives", int(df_src["n"][0]) if not df_src.empty else 0)

    df_lang = q("SELECT COUNT(DISTINCT language) AS n FROM gold_dim_articles WHERE language IS NOT NULL")
    col4.metric("Langues détectées", int(df_lang["n"][0]) if not df_lang.empty else 0)

    st.divider()
    col_a, col_b = st.columns(2)

    with col_a:
        st.subheader("Volume quotidien")
        df = q("SELECT dt, nb_articles FROM gold_articles_par_jour ORDER BY dt")
        if not df.empty:
            fig = px.line(df, x="dt", y="nb_articles", markers=True,
                          title="Articles publiés par jour")
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Pas encore de données — attendez le premier cycle d'Airflow.")

    with col_b:
        st.subheader("Par source")
        df = q("""SELECT source, SUM(nb_articles) AS total
                  FROM gold_articles_par_source
                  GROUP BY source ORDER BY total DESC""")
        if not df.empty:
            fig = px.pie(df, names="source", values="total", hole=0.4)
            st.plotly_chart(fig, use_container_width=True)

    st.subheader("Par langue")
    df = q("""SELECT language, SUM(nb_articles) AS total
              FROM gold_articles_par_langue
              GROUP BY language ORDER BY total DESC""")
    if not df.empty:
        st.bar_chart(df.set_index("language"))

# ===================== TAB 2 — TENDANCES =====================
with tab2:
    st.subheader("Top mots-clés (toute période)")
    df = q("""SELECT mot, SUM(frequence) AS freq
              FROM gold_top_mots_cles
              GROUP BY mot ORDER BY freq DESC LIMIT 50""")
    if not df.empty:
        fig = px.bar(df, x="freq", y="mot", orientation="h", height=900,
                     title="50 mots les plus fréquents")
        fig.update_yaxes(autorange="reversed")
        st.plotly_chart(fig, use_container_width=True)

    st.divider()
    st.subheader("Top catégories")
    df = q("""SELECT category, source, SUM(nb_articles) AS total
              FROM gold_articles_par_categorie
              GROUP BY category, source ORDER BY total DESC LIMIT 30""")
    if not df.empty:
        fig = px.treemap(df, path=["source", "category"], values="total",
                         title="Catégories par source")
        st.plotly_chart(fig, use_container_width=True)

    st.divider()
    st.subheader("Derniers articles")
    df = q("""SELECT scraped_at_ts, source, title, category, language, url
              FROM gold_dim_articles
              ORDER BY scraped_at_ts DESC LIMIT 50""")
    if not df.empty:
        st.dataframe(df, use_container_width=True,
                     column_config={"url": st.column_config.LinkColumn("url")})

# ===================== TAB 3 — QUALITÉ =====================
with tab3:
    st.subheader("Derniers contrôles de qualité")
    df = q("""SELECT run_ts, check_name, layer, dimension,
                     rows_checked, rows_failed, success
              FROM governance.quality_runs
              ORDER BY run_ts DESC LIMIT 100""")
    if not df.empty:
        df["status"] = df["success"].map({True: "✅", False: "❌"})
        st.dataframe(df, use_container_width=True)

        col1, col2 = st.columns(2)
        with col1:
            agg = (df.groupby("dimension")["success"].mean() * 100).reset_index()
            agg.columns = ["dimension", "taux_reussite_pct"]
            fig = px.bar(agg, x="dimension", y="taux_reussite_pct",
                         title="Taux de réussite par dimension (%)",
                         color="dimension", range_y=[0, 100])
            st.plotly_chart(fig, use_container_width=True)
        with col2:
            recent = df.head(20)[["check_name", "rows_failed", "rows_checked"]]
            recent["fail_rate"] = recent["rows_failed"] / recent["rows_checked"].clip(lower=1)
            fig = px.bar(recent, x="check_name", y="fail_rate",
                         title="Taux d'échec par contrôle (20 derniers)")
            fig.update_xaxes(tickangle=45)
            st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Aucun run qualité pour l'instant.")

# ===================== TAB 4 — GOUVERNANCE =====================
with tab4:
    st.subheader("Catalogue de données")
    df = q("""SELECT table_name, layer, description, owner,
                     refresh_cadence, retention_days, pii
              FROM governance.data_catalog
              ORDER BY layer, table_name""")
    if not df.empty:
        st.dataframe(df, use_container_width=True)

    st.divider()
    st.subheader("Lineage (traçabilité des transformations)")
    df = q("""SELECT source_table, target_table, job, transformations
              FROM governance.lineage ORDER BY id""")
    if not df.empty:
        st.dataframe(df, use_container_width=True)
