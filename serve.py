"""
serve.py — API REST des établissements enrichis.

Expose les données Sirene × BDNB via FastAPI.
Swagger disponible sur http://localhost:8000/docs

Lancement :
    uvicorn serve:app --reload

Production note : remplacer DuckDB par BigQuery (google-cloud-bigquery),
déployer sur Cloud Run derrière un API Gateway avec auth JWT.
"""

import json
from contextlib import asynccontextmanager
from pathlib import Path

import duckdb
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

DB_PATH = Path("data/sirene.duckdb")

# ── Connexion partagée (read-only, thread-safe en lecture) ─────────────────────

_con: duckdb.DuckDBPyConnection | None = None


def get_con() -> duckdb.DuckDBPyConnection:
    global _con
    if _con is None:
        _con = duckdb.connect(str(DB_PATH), read_only=True)
    return _con


@asynccontextmanager
async def lifespan(app: FastAPI):
    get_con()  # ouvre la connexion au démarrage
    yield
    if _con:
        _con.close()


# ── Application ────────────────────────────────────────────────────────────────

app = FastAPI(
    title="API Établissements enrichis",
    description="""
API d'accès aux données **Sirene × BDNB** enrichies.

Chaque établissement actif est géocodé (BAN) et croisé avec la Base de Données
Nationale des Bâtiments pour exposer les caractéristiques énergétiques (DPE,
consommation, période de construction).

**Sources :**
- [Sirene INSEE](https://www.data.gouv.fr/fr/datasets/base-sirene-des-entreprises-et-de-leurs-etablissements-siren-siret/)
- [BAN](https://adresse.data.gouv.fr/)
- [BDNB](https://bdnb.io/)
    """,
    version="0.1.0",
    lifespan=lifespan,
)


# ── Modèles Pydantic ───────────────────────────────────────────────────────────

class EtablissementSummary(BaseModel):
    siret: str
    nom_etablissement: str | None
    adresse_complete: str | None
    code_postal: str | None
    commune: str | None
    activite: str | None = Field(description="Code NAF (ex. 6201Z)")
    classe_bilan_dpe: str | None = Field(None, description="Classe DPE (A–G)")
    conso_5_usages_ep_m2: float | None = Field(None, description="Consommation énergie primaire (kWh/m²/an)")
    latitude: float | None
    longitude: float | None


class EtablissementDetail(EtablissementSummary):
    siren: str | None
    ban_score: float | None = Field(None, description="Score de géocodage BAN (0–1)")
    ban_result_type: str | None = Field(None, description="Précision du géocodage (housenumber, street…)")
    periode_construction: str | None
    type_batiment: str | None
    bdnb_batiment_groupe_id: str | None
    geom_geojson: str | None = Field(None, description="Géométrie du bâtiment (GeoJSON, WGS84)")


class DpeDistribution(BaseModel):
    classe: str
    count: int
    pct: float = Field(description="Part en %")


class StatsResponse(BaseModel):
    total_etablissements: int
    total_avec_dpe: int
    pct_avec_dpe: float
    distribution_dpe: list[DpeDistribution]


class FeatureCollection(BaseModel):
    type: str = "FeatureCollection"
    features: list[dict]


# ── Helpers ────────────────────────────────────────────────────────────────────

def _row_to_summary(row) -> dict:
    # colonnes : siret, nom_etablissement, adresse_complete, codePostal, commune,
    #            activitePrincipale, classe_bilan_dpe, conso_5_usages_ep_m2, latitude, longitude
    return {
        "siret":               row[0],
        "nom_etablissement":   row[1] or None,
        "adresse_complete":    row[2] or None,
        "code_postal":         row[3] or None,
        "commune":             row[4] or None,
        "activite":            row[5] or None,
        "classe_bilan_dpe":    row[6] or None,
        "conso_5_usages_ep_m2": row[7],
        "latitude":            row[8],
        "longitude":           row[9],
    }


def _row_to_detail(row) -> dict:
    # colonnes : siret, siren, nom_etablissement, adresse_complete, codePostal, commune,
    #            activitePrincipale, classe_bilan_dpe, conso_5_usages_ep_m2, latitude, longitude,
    #            ban_score, ban_result_type, periode_construction, type_batiment,
    #            bdnb_batiment_groupe_id, geom_geojson
    return {
        "siret":                  row[0],
        "siren":                  row[1] or None,
        "nom_etablissement":      row[2] or None,
        "adresse_complete":       row[3] or None,
        "code_postal":            row[4] or None,
        "commune":                row[5] or None,
        "activite":               row[6] or None,
        "classe_bilan_dpe":       row[7] or None,
        "conso_5_usages_ep_m2":   row[8],
        "latitude":               row[9],
        "longitude":              row[10],
        "ban_score":              row[11],
        "ban_result_type":        row[12] or None,
        "periode_construction":   row[13] or None,
        "type_batiment":          row[14] or None,
        "bdnb_batiment_groupe_id": row[15] or None,
        "geom_geojson":           row[16] or None,
    }


# ── Endpoints ──────────────────────────────────────────────────────────────────

@app.get("/health", tags=["Système"])
def health():
    """Vérifie que l'API et la base DuckDB sont disponibles."""
    try:
        count = get_con().execute("SELECT COUNT(*) FROM enriched").fetchone()[0]
        return {"status": "ok", "etablissements_enrichis": count}
    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))


@app.get(
    "/etablissements",
    response_model=list[EtablissementSummary],
    tags=["Établissements"],
    summary="Liste des établissements enrichis",
)
def list_etablissements(
    code_postal: str | None = Query(None, description="Filtre par code postal (préfixe, ex. 75006)"),
    dpe: str | None = Query(None, description="Classe DPE (A, B, C, D, E, F ou G)"),
    naf: str | None = Query(None, description="Code NAF exact (ex. 6201Z)"),
    limit: int = Query(100, ge=1, le=1000, description="Nombre de résultats (max 1 000)"),
    offset: int = Query(0, ge=0, description="Décalage pour la pagination"),
):
    """
    Retourne la liste paginée des établissements enrichis.

    Filtres combinables : code postal, classe DPE, code NAF.
    """
    where, params = ["1=1"], []

    if code_postal:
        where.append("e.codePostalEtablissement LIKE ?")
        params.append(code_postal + "%")
    if dpe:
        where.append("e.classe_bilan_dpe = ?")
        params.append(dpe.upper())
    if naf:
        where.append("e.activitePrincipaleEtablissement = ?")
        params.append(naf)

    sql = f"""
        SELECT e.siret, e.nom_etablissement, e.adresse_complete,
               e.codePostalEtablissement, e.libelleCommuneEtablissement,
               e.activitePrincipaleEtablissement,
               e.classe_bilan_dpe, e.conso_5_usages_ep_m2,
               e.latitude, e.longitude
        FROM enriched e
        WHERE {' AND '.join(where)}
        ORDER BY e.siret
        LIMIT ? OFFSET ?
    """
    params += [limit, offset]

    try:
        rows = get_con().execute(sql, params).fetchall()
    except Exception as ex:
        raise HTTPException(status_code=500, detail=str(ex))

    return [_row_to_summary(r) for r in rows]


@app.get(
    "/etablissements/{siret}",
    response_model=EtablissementDetail,
    tags=["Établissements"],
    summary="Détail d'un établissement par SIRET",
)
def get_etablissement(siret: str):
    """
    Retourne toutes les données d'un établissement : Sirene, géocodage BAN,
    caractéristiques BDNB et géométrie du bâtiment (GeoJSON).
    """
    sql = """
        SELECT e.siret, e.siren, e.nom_etablissement, e.adresse_complete,
               e.codePostalEtablissement, e.libelleCommuneEtablissement,
               e.activitePrincipaleEtablissement,
               e.classe_bilan_dpe, e.conso_5_usages_ep_m2,
               e.latitude, e.longitude,
               e.ban_score, e.ban_result_type,
               e.periode_construction, e.type_batiment,
               e.bdnb_batiment_groupe_id, e.geom_geojson
        FROM enriched e
        WHERE e.siret = ?
        LIMIT 1
    """
    try:
        row = get_con().execute(sql, [siret]).fetchone()
    except Exception as ex:
        raise HTTPException(status_code=500, detail=str(ex))

    if row is None:
        raise HTTPException(status_code=404, detail=f"SIRET {siret} introuvable.")

    return _row_to_detail(row)


@app.get(
    "/stats/dpe",
    response_model=StatsResponse,
    tags=["Statistiques"],
    summary="Distribution des classes DPE",
)
def stats_dpe(
    code_postal: str | None = Query(None, description="Restreindre à un code postal (préfixe)"),
):
    """
    Retourne la distribution des classes DPE sur l'ensemble des établissements
    enrichis, avec le taux de couverture global.
    """
    where, params = ["1=1"], []
    if code_postal:
        where.append("codePostalEtablissement LIKE ?")
        params.append(code_postal + "%")
    w = " AND ".join(where)

    try:
        con = get_con()
        total = con.execute(f"SELECT COUNT(*) FROM enriched WHERE {w}", params).fetchone()[0]
        avec_dpe = con.execute(
            f"SELECT COUNT(*) FROM enriched WHERE {w} AND classe_bilan_dpe IS NOT NULL",
            params,
        ).fetchone()[0]
        dist = con.execute(
            f"""
            SELECT classe_bilan_dpe, COUNT(*) AS n
            FROM enriched
            WHERE {w} AND classe_bilan_dpe IS NOT NULL
            GROUP BY classe_bilan_dpe
            ORDER BY classe_bilan_dpe
            """,
            params,
        ).fetchall()
    except Exception as ex:
        raise HTTPException(status_code=500, detail=str(ex))

    return {
        "total_etablissements": total,
        "total_avec_dpe": avec_dpe,
        "pct_avec_dpe": round(avec_dpe / total * 100, 1) if total else 0.0,
        "distribution_dpe": [
            {"classe": r[0], "count": r[1], "pct": round(r[1] / avec_dpe * 100, 1) if avec_dpe else 0.0}
            for r in dist
        ],
    }


@app.get(
    "/batiments/geojson",
    response_class=JSONResponse,
    tags=["Géospatial"],
    summary="Bâtiments enrichis au format GeoJSON",
)
def batiments_geojson(
    code_postal: str | None = Query(None, description="Filtre par code postal"),
    dpe: str | None = Query(None, description="Classe DPE (A–G)"),
    limit: int = Query(500, ge=1, le=2000),
):
    """
    Retourne une FeatureCollection GeoJSON des bâtiments enrichis
    (polygones BDNB en WGS84 ou points BAN en fallback).

    Utilisable directement dans QGIS, Kepler.gl, Mapbox, etc.
    """
    where, params = ["latitude IS NOT NULL"], []
    if code_postal:
        where.append("codePostalEtablissement LIKE ?")
        params.append(code_postal + "%")
    if dpe:
        where.append("classe_bilan_dpe = ?")
        params.append(dpe.upper())
    w = " AND ".join(where)

    try:
        rows = get_con().execute(
            f"""
            SELECT siret, nom_etablissement, adresse_complete,
                   activitePrincipaleEtablissement, classe_bilan_dpe,
                   conso_5_usages_ep_m2, periode_construction, type_batiment,
                   latitude, longitude, geom_geojson
            FROM enriched
            WHERE {w}
            LIMIT ?
            """,
            params + [limit],
        ).fetchall()
    except Exception as ex:
        raise HTTPException(status_code=500, detail=str(ex))

    features = []
    for r in rows:
        geom = None
        if r[10]:
            try:
                geom = json.loads(r[10])
            except Exception:
                pass
        if geom is None and r[8] is not None and r[9] is not None:
            geom = {"type": "Point", "coordinates": [r[9], r[8]]}
        if geom is None:
            continue

        features.append({
            "type": "Feature",
            "geometry": geom,
            "properties": {
                "siret":               r[0],
                "nom":                 r[1],
                "adresse":             r[2],
                "activite":            r[3],
                "classe_bilan_dpe":    r[4],
                "conso_ep_m2":         r[5],
                "periode_construction": r[6],
                "type_batiment":       r[7],
            },
        })

    return {"type": "FeatureCollection", "features": features}
