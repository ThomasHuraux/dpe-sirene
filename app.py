"""
app.py — Dashboard Streamlit du pipeline Sirene.

Quatre onglets :
  - Qualité        : rapport des contrôles qualité
  - Enrichissement : distribution DPE, top activités dans les passoires
  - Exploration    : filtres par code postal / activité, tableau paginé
  - Carte          : polygones bâtiments cliquables, streamés depuis DuckDB par bbox viewport

Principe : aucun chargement de la table complète en pandas.
Toute requête = agrégation SQL DuckDB, résultat < quelques milliers de lignes.
Sur l'onglet Carte, streamlit-folium expose les bounds courantes à chaque
pan/zoom — utilisées comme bbox pour la requête DuckDB suivante.

Production note: remplacer Streamlit par Metabase ou Looker Studio connecté
à BigQuery. Streamlit est adapté au POC mono-utilisateur mais ne scale pas
pour un usage multi-utilisateurs concurrent.
"""

import json
from pathlib import Path

import duckdb
import folium
import pandas as pd
import streamlit as st
from streamlit_folium import st_folium

from naf_labels import get_naf_label

DB_PATH = Path("data/sirene.duckdb")
REPORT_PATH = Path("data/quality_report.json")

DPE_COLORS = {
    "A": "#009a44",
    "B": "#51b849",
    "C": "#b8d733",
    "D": "#f5e800",
    "E": "#f5a800",
    "F": "#f07100",
    "G": "#e2001a",
}

st.set_page_config(
    page_title="Pipeline Sirene",
    page_icon="🏢",
    layout="wide",
)

st.title("🏢 Pipeline Sirene")


# ── Connexion DuckDB ───────────────────────────────────────────────────────────

@st.cache_resource
def get_connection() -> duckdb.DuckDBPyConnection:
    """
    Ouvre une connexion DuckDB en lecture seule, partagée entre tous les reruns.

    Production note: @st.cache_resource crée une connexion par processus worker
    Streamlit. En production, chaque requête irait directement sur BigQuery via
    le client BigQuery Python, sans état de connexion persistant.
    """
    if not DB_PATH.exists():
        return None
    return duckdb.connect(str(DB_PATH), read_only=True)


def query_df(sql: str, params: list | None = None) -> pd.DataFrame | None:
    """Exécute une requête DuckDB et retourne un DataFrame. Retourne None sur erreur."""
    con = get_connection()
    if con is None:
        return None
    try:
        if params:
            return con.execute(sql, params).df()
        return con.execute(sql).df()
    except duckdb.CatalogException:
        return None
    except Exception as e:
        st.error(f"Erreur DuckDB : {e}")
        return None


# ── Tab Qualité ────────────────────────────────────────────────────────────────

def render_quality_tab() -> None:
    """
    Affiche le rapport de qualité produit par quality.py.
    Lit quality_report.json — aucune requête DuckDB dans cet onglet.
    """
    st.header("Rapport de qualité")

    if not REPORT_PATH.exists():
        st.warning(
            "Rapport introuvable. Lancez d'abord :\n```\npython quality.py\n```"
        )
        return

    with open(REPORT_PATH, encoding="utf-8") as f:
        report = json.load(f)

    total = report["total_rows"]
    addr = report.get("address_profile", {})

    geocodable_complete = addr.get("geocodable_complete", {}).get("count", 0)
    geocodable_rate = addr.get("geocodable_complete", {}).get("rate", 0)

    # Métriques principales
    col1, col2 = st.columns(2)
    col1.metric("Établissements actifs", f"{total:,}")
    col2.metric(
        "Adresses géocodables (précises)",
        f"{geocodable_complete:,}",
        delta=f"{geocodable_rate*100:.1f}% du total",
    )

    st.divider()

    # Profil d'adresse
    st.subheader("Capacité de géocodage")
    addr_rows = [
        {
            "Niveau d'adresse": stats["label"],
            "Établissements": stats["count"],
            "Part (%)": round(stats["rate"] * 100, 2),
        }
        for stats in addr.values()
    ]
    st.dataframe(
        pd.DataFrame(addr_rows),
        column_config={
            "Part (%)": st.column_config.ProgressColumn(
                "Part (%)", min_value=0, max_value=100, format="%.2f%%"
            ),
        },
        use_container_width=True,
        hide_index=True,
    )

    st.divider()

    # Complétude par colonne
    st.subheader("Complétude par colonne")
    completeness = report["completeness"]
    comp_rows = []
    for col, stats in completeness.items():
        rate = stats["null_rate"] * 100
        comp_rows.append({
            "Colonne": col,
            "Valeurs manquantes": stats["null_count"],
            "Complétude (%)": round(100 - rate, 2),
        })

    st.dataframe(
        pd.DataFrame(comp_rows),
        column_config={
            "Complétude (%)": st.column_config.ProgressColumn(
                "Complétude (%)", min_value=0, max_value=100, format="%.2f%%"
            ),
        },
        use_container_width=True,
        hide_index=True,
    )

    st.caption(f"Rapport généré le : {report.get('generated_at', 'N/A')}")


# ── Tab Enrichissement ─────────────────────────────────────────────────────────

def render_enrichment_tab() -> None:
    """
    Affiche la distribution DPE et le top des activités dans les passoires (F/G).
    Toutes les données proviennent d'agrégations SQL sur la table `enriched`.
    """
    st.header("Enrichissement énergétique")

    # Distribution DPE
    st.subheader("Distribution des classes DPE")
    df_dpe = query_df("""
        SELECT
            COALESCE(classe_bilan_dpe, 'N/A') AS classe,
            COUNT(*) AS etablissements
        FROM enriched
        GROUP BY classe_bilan_dpe
        ORDER BY classe
    """)

    if df_dpe is None:
        st.warning("Table `enriched` indisponible. Lancez d'abord :\n```\npython enrich.py --sample 10000\n```")
        return

    if df_dpe.empty:
        st.info("Aucun établissement enrichi pour l'instant.")
        return

    col1, col2 = st.columns([2, 1])
    with col1:
        st.bar_chart(df_dpe.set_index("classe")["etablissements"])
    with col2:
        total_enriched = df_dpe["etablissements"].sum()
        geocoded = query_df(
            "SELECT COUNT(*) AS n FROM enriched WHERE latitude IS NOT NULL"
        )
        bdnb_enriched = query_df(
            "SELECT COUNT(*) AS n FROM enriched WHERE classe_bilan_dpe IS NOT NULL"
        )
        st.metric("Total enrichis", f"{total_enriched:,}")
        if geocoded is not None:
            st.metric("Géocodés (BAN)", f"{geocoded['n'].iloc[0]:,}")
        if bdnb_enriched is not None:
            st.metric("Avec DPE (BDNB)", f"{bdnb_enriched['n'].iloc[0]:,}")

    st.divider()

    # Top activités passoires F/G
    st.subheader("Top passoires énergétiques (classes F et G)")
    df_top = query_df("""
        SELECT
            activitePrincipaleEtablissement AS code_naf,
            COUNT(*) AS etablissements
        FROM enriched
        WHERE classe_bilan_dpe IN ('F', 'G')
        GROUP BY activitePrincipaleEtablissement
        ORDER BY etablissements DESC
        LIMIT 15
    """)

    if df_top is not None and not df_top.empty:
        df_top.insert(1, "activite", df_top["code_naf"].apply(get_naf_label))
        st.dataframe(
            df_top,
            column_config={
                "code_naf": st.column_config.TextColumn("Code NAF"),
                "activite": st.column_config.TextColumn("Activité"),
                "etablissements": st.column_config.ProgressColumn(
                    "Établissements",
                    min_value=0,
                    max_value=int(df_top["etablissements"].max()),
                    format="%d",
                ),
            },
            use_container_width=True,
            hide_index=True,
        )
    else:
        st.info("Aucun établissement classé F ou G dans les données enrichies.")


# ── Tab Exploration ────────────────────────────────────────────────────────────

def render_exploration_tab() -> None:
    """
    Tableau filtrable et paginé des établissements enrichis.

    Filtres : code postal (préfixe) et code NAF.
    Requêtes paramétrées DuckDB — pas d'interpolation de chaîne (protection SQLi).
    Pagination via LIMIT/OFFSET sans chargement complet en mémoire.
    """
    st.header("Exploration des établissements")

    col1, col2 = st.columns(2)
    with col1:
        cp_filter = st.text_input(
            "Code postal (ou préfixe)",
            placeholder="ex: 75, 69001, 33000",
        ).strip()
    with col2:
        naf_filter = st.text_input(
            "Code activité NAF",
            placeholder="ex: 4711B, 6201Z",
        ).strip()

    # Construction de la clause WHERE avec paramètres
    where_clauses = []
    params = []

    if cp_filter:
        where_clauses.append("codePostalEtablissement LIKE ?")
        params.append(cp_filter + "%")

    if naf_filter:
        where_clauses.append("activitePrincipaleEtablissement = ?")
        params.append(naf_filter)

    where_sql = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""

    # Table source : enriched si disponible, sinon sirene
    source_table = "enriched"
    count_df = query_df(f"SELECT COUNT(*) AS n FROM {source_table} {where_sql}", params)
    if count_df is None:
        source_table = "sirene"
        count_df = query_df(f"SELECT COUNT(*) AS n FROM {source_table} {where_sql}", params)

    if count_df is None:
        st.warning("Base de données non disponible. Lancez `python ingest.py` en premier.")
        return

    total_count = int(count_df["n"].iloc[0])
    st.caption(f"**{total_count:,}** établissements correspondent aux filtres — source : `{source_table}`")

    # Pagination
    page_size = 100
    max_page = max(1, (total_count + page_size - 1) // page_size)
    page = st.number_input("Page", min_value=1, max_value=max_page, value=1, step=1)
    offset = (page - 1) * page_size

    # Colonnes selon la table source
    if source_table == "enriched":
        select_cols = """
            siret, siren, adresse_complete,
            activitePrincipaleEtablissement AS code_naf,
            classe_bilan_dpe, ban_score
        """
    else:
        select_cols = """
            siret, siren,
            CONCAT_WS(' ',
                numeroVoieEtablissement,
                typeVoieEtablissement,
                libelleVoieEtablissement,
                codePostalEtablissement,
                libelleCommuneEtablissement
            ) AS adresse_complete,
            activitePrincipaleEtablissement AS code_naf,
            NULL AS classe_bilan_dpe,
            NULL AS ban_score
        """

    df = query_df(
        f"""
        SELECT {select_cols}
        FROM {source_table}
        {where_sql}
        ORDER BY siret
        LIMIT {page_size} OFFSET {offset}
        """,
        params,
    )

    if df is not None and not df.empty:
        # Coloration de la colonne DPE si présente
        def color_dpe(val):
            color = DPE_COLORS.get(val, "#cccccc")
            return f"background-color: {color}; color: white; font-weight: bold;"

        styled = df.style
        if "classe_bilan_dpe" in df.columns:
            styled = styled.map(color_dpe, subset=["classe_bilan_dpe"])

        st.dataframe(styled, use_container_width=True, hide_index=True)
        st.caption(f"Page {page}/{max_page} — {page_size} lignes par page")
    elif df is not None:
        st.info("Aucun résultat pour ces filtres.")


# ── Tab Carte ──────────────────────────────────────────────────────────────────

MAP_DEFAULT_LAT = 48.8496
MAP_DEFAULT_LON = 2.3336
MAP_DEFAULT_ZOOM = 16
MAP_FIXED_ZOOM = 16  # zoom verrouillé pour la démo


def _dpe_color(classe: str) -> str:
    """Retourne la couleur hex correspondant à la classe DPE."""
    return DPE_COLORS.get(classe or "", "#888888")


def _build_feature(row: dict) -> dict:
    """
    Construit un feature GeoJSON depuis une ligne enrichie.
    Si geom_geojson est disponible, utilise le polygone bâtiment.
    Sinon, crée un point (cercle) depuis lat/lon.
    """
    props = {
        "siret": row.get("siret", ""),
        "adresse": row.get("adresse_complete", ""),
        "naf": row.get("activitePrincipaleEtablissement", ""),
        "dpe": row.get("classe_bilan_dpe") or "N/A",
        "conso": row.get("conso_5_usages_ep_m2"),
        "construction": row.get("periode_construction", ""),
        "type": row.get("type_batiment", ""),
        "color": _dpe_color(row.get("classe_bilan_dpe")),
    }

    raw = row.get("geom_geojson")
    if raw and isinstance(raw, str):
        try:
            geom = json.loads(raw)
            return {"type": "Feature", "geometry": geom, "properties": props}
        except Exception:
            pass

    # Fallback point
    lat, lon = row.get("latitude"), row.get("longitude")
    if lat is not None and lon is not None:
        return {
            "type": "Feature",
            "geometry": {"type": "Point", "coordinates": [lon, lat]},
            "properties": props,
        }
    return None


@st.cache_data(show_spinner="Chargement des bâtiments…")
def _load_all_enriched() -> pd.DataFrame:
    """Charge uniquement les bâtiments avec un DPE renseigné (mis en cache)."""
    return query_df(
        """
        SELECT siret, nom_etablissement, adresse_complete, activitePrincipaleEtablissement,
               classe_bilan_dpe, conso_5_usages_ep_m2, periode_construction,
               type_batiment, latitude, longitude, geom_geojson
        FROM enriched
        WHERE classe_bilan_dpe IS NOT NULL
          AND latitude IS NOT NULL AND longitude IS NOT NULL
        """
    )


def render_map_tab() -> None:
    """
    Carte interactive des bâtiments enrichis.
    Zoom fixe (niveau rue), tous les bâtiments chargés en une passe et mis en cache.

    Production note: sur BigQuery, même logique mais rendu côté client via
    deck.gl / Kepler.gl avec tuiles vectorielles — pas de limite de features.
    """
    st.header("Carte des bâtiments enrichis")

    df = _load_all_enriched()

    if df is None or df.empty:
        st.info("Aucun bâtiment enrichi disponible. Lancez `python enrich.py` d'abord.")
        return

    n_total = len(df)
    n_geom  = df["geom_geojson"].apply(lambda x: isinstance(x, str)).sum()

    m = folium.Map(
        location=[MAP_DEFAULT_LAT, MAP_DEFAULT_LON],
        zoom_start=MAP_FIXED_ZOOM,
        min_zoom=MAP_FIXED_ZOOM,
        max_zoom=MAP_FIXED_ZOOM,
        tiles="CartoDB positron",
        zoom_control=False,
    )

    # ── FeatureCollection unique ───────────────────────────────────────────────
    # Un seul layer Leaflet au lieu de N×GeoJson/CircleMarker individuels.
    # Leaflet batchise le rendu → x10-x100 plus rapide.
    def _row_html(label: str, value: str) -> str:
        return (
            f"<tr>"
            f"<td style='color:#888;padding:1px 8px 1px 0;white-space:nowrap'>{label}</td>"
            f"<td style='padding:1px 0'>{value}</td>"
            f"</tr>"
        )

    features = []
    for row in df.itertuples(index=False):
        raw_geom = row.geom_geojson
        lat, lon = row.latitude, row.longitude
        nom      = row.nom_etablissement if isinstance(row.nom_etablissement, str) else ""
        naf_code = row.activitePrincipaleEtablissement if isinstance(row.activitePrincipaleEtablissement, str) else ""
        dpe      = row.classe_bilan_dpe or "N/A"

        if isinstance(raw_geom, str):
            try:
                geom = json.loads(raw_geom)
            except Exception:
                geom = None
        else:
            geom = None

        if geom is None:
            if lat is None or lon is None:
                continue
            geom = {"type": "Point", "coordinates": [lon, lat]}

        naf_label   = get_naf_label(naf_code)
        color       = _dpe_color(row.classe_bilan_dpe)
        adresse     = row.adresse_complete if isinstance(row.adresse_complete, str) else ""
        siret       = row.siret if isinstance(row.siret, str) else ""
        conso       = row.conso_5_usages_ep_m2
        construction = row.periode_construction if isinstance(row.periode_construction, str) else ""
        type_bat    = row.type_batiment if isinstance(row.type_batiment, str) else ""

        header = f"<b style='font-size:14px'>{nom}</b><br>" if nom else ""
        if adresse:
            header += f"<span style='color:#555;font-size:12px'>{adresse}</span><br>"

        tooltip_rows = []
        if siret:
            tooltip_rows.append(_row_html("SIRET", siret))
        if naf_label:
            tooltip_rows.append(_row_html("Activité", naf_label))
        tooltip_rows.append(_row_html("DPE", f"<b style='color:{color}'>{dpe}</b>"))
        if pd.notna(conso):
            tooltip_rows.append(_row_html("Conso", f"{int(conso)} kWh/m²/an"))
        if construction:
            tooltip_rows.append(_row_html("Construction", construction))
        if type_bat:
            tooltip_rows.append(_row_html("Type", type_bat))

        tooltip_text = header + f"<table style='font-size:12px;border-collapse:collapse'>{''.join(tooltip_rows)}</table>"

        features.append({
            "type": "Feature",
            "geometry": geom,
            "properties": {
                "tooltip":  tooltip_text,
                "color":    _dpe_color(row.classe_bilan_dpe),
            },
        })

    feature_collection = {"type": "FeatureCollection", "features": features}

    folium.GeoJson(
        feature_collection,
        style_function=lambda f: {
            "fillColor": f["properties"]["color"],
            "color":     f["properties"]["color"],
            "weight":    1,
            "fillOpacity": 0.6,
            "radius":    6,  # pour les Points (CircleMarker via GeoJson)
        },
        marker=folium.CircleMarker(radius=6),
        tooltip=folium.GeoJsonTooltip(
            fields=["tooltip"],
            aliases=[""],
            localize=False,
            sticky=True,
            style="background:white;border:none;box-shadow:2px 2px 6px rgba(0,0,0,.2);padding:6px 10px;border-radius:6px;font-size:13px;",
        ),
    ).add_to(m)

    # Légende DPE
    legend_html = (
        "<div style='position:fixed;bottom:30px;left:30px;z-index:1000;"
        "background:white;padding:10px;border-radius:8px;"
        "box-shadow:0 2px 6px rgba(0,0,0,.3);font-size:13px'>"
        "<b>Classe DPE</b><br>"
    )
    for cls, col in DPE_COLORS.items():
        legend_html += (
            f"<span style='background:{col};color:white;padding:1px 6px;"
            f"border-radius:3px;margin:2px;display:inline-block'>{cls}</span> "
        )
    legend_html += "</div>"
    m.get_root().html.add_child(folium.Element(legend_html))

    st_folium(m, use_container_width=True, height=620, returned_objects=[], key="main_map")

    st.caption(f"{n_total:,} établissements enrichis · {n_geom:,} avec polygone bâtiment")


# ── Layout principal ───────────────────────────────────────────────────────────

con = get_connection()
if con is None:
    st.error(
        "Base DuckDB introuvable (`data/sirene.duckdb`).\n\n"
        "Lancez d'abord :\n```\npython ingest.py\n```"
    )
    st.stop()

tab1, tab2, tab3, tab4 = st.tabs(
    ["📊 Qualité", "⚡ Enrichissement", "🔍 Exploration", "🗺️ Carte"]
)

with tab1:
    render_quality_tab()

with tab2:
    render_enrichment_tab()

with tab3:
    render_exploration_tab()

with tab4:
    render_map_tab()
