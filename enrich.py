"""
enrich.py — Enrichissement des établissements Sirene.

Étapes :
  1. Construction d'une adresse normalisée depuis les champs Sirene
  2. Géocodage par batch via l'API BAN (api-adresse.data.gouv.fr)
  3. Croisement avec la BDNB (bdnb.io) pour les caractéristiques énergétiques
  4. Écriture des résultats dans la table `enriched` de DuckDB

Production note:
  - Géocodage → remplacer par addok self-hosted ou Géoplateforme bulk (async, >1M addr/h)
  - BDNB → charger le dump PostGIS complet dans BigQuery, croisement via ST_WITHIN()
    en une seule requête SQL spatiale sur tout le dataset (pas d'appel API unitaire)
  - Orchestration → DAG Airflow avec tâches parallèles par département
"""

import argparse
import csv
import io
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import requests
from pyproj import Transformer

logger = logging.getLogger(__name__)

_L93_TO_WGS84 = Transformer.from_crs("EPSG:2154", "EPSG:4326", always_xy=True)

DEFAULT_DB = Path("data/sirene.duckdb")
BAN_URL = "https://api-adresse.data.gouv.fr/search/csv/"
BDNB_URL = "https://api.bdnb.io/v1/bdnb/donnees/batiment_groupe_complet/adresse"
BATCH_SIZE = 1000
MIN_BAN_SCORE = 0.6


def _transform_geom_to_wgs84(geom: dict) -> dict:
    """
    Convertit récursivement les coordonnées d'un GeoJSON de EPSG:2154 (Lambert 93)
    vers WGS84 (EPSG:4326). Folium/Leaflet attend du WGS84.
    Retourne le dict modifié en place.
    """
    def _transform_coords(coords):
        if not coords:
            return coords
        if isinstance(coords[0], (int, float)):
            lon, lat = _L93_TO_WGS84.transform(coords[0], coords[1])
            return [lon, lat]
        return [_transform_coords(c) for c in coords]

    geom["coordinates"] = _transform_coords(geom.get("coordinates", []))
    return geom


# ── Normalisation d'adresse ────────────────────────────────────────────────────

def build_address(row: dict) -> str:
    """
    Construit une adresse normalisée depuis les colonnes Sirene.

    Format : "{numero} {type_voie} {libelle_voie}, {code_postal} {commune}"
    Les composants None ou vides sont ignorés. Retourne une chaîne vide
    si les données sont insuffisantes pour former une adresse exploitable.

    Exemple : "12 RUE DE LA PAIX, 75001 PARIS"
    """
    parts = []

    street_parts = [
        row.get("numeroVoieEtablissement"),
        row.get("typeVoieEtablissement"),
        row.get("libelleVoieEtablissement"),
    ]
    street = " ".join(p.strip() for p in street_parts if p and p.strip())
    if street:
        parts.append(street)

    cp = (row.get("codePostalEtablissement") or "").strip()
    commune = (row.get("libelleCommuneEtablissement") or "").strip().upper()
    locality = " ".join(p for p in [cp, commune] if p)
    if locality:
        parts.append(locality)

    return ", ".join(parts)


# ── Géocodage BAN ──────────────────────────────────────────────────────────────

def geocode_batch(
    addresses: list[dict],
    session: requests.Session,
    retries: int = 3,
    backoff: float = 1.0,
) -> list[dict]:
    """
    Géocode un batch d'adresses (max 1000) via l'API BAN /search/csv/.

    Construit un CSV en mémoire avec les colonnes siret + adresse_complete,
    l'envoie en multipart/form-data, parse la réponse CSV et retourne
    une liste de dicts enrichis.

    Sur HTTP 429 : attend retry-after (défaut 5s) et réessaie.
    Sur toute autre erreur réseau ou HTTP : retourne des lat/lon NULL
    pour tout le batch (dégradation gracieuse, pas de crash).

    Args:
        addresses: liste de dicts avec clés 'siret' et 'adresse_complete'.
        session:   Session requests partagée pour la réutilisation des connexions.
        retries:   Nombre maximum de tentatives en cas d'erreur transitoire.
        backoff:   Multiplicateur de délai initial (double à chaque retry).

    Returns:
        Liste de dicts : siret, latitude, longitude, ban_score, ban_result_type.

    Production note: remplacer par httpx.AsyncClient + asyncio.gather avec
    sémaphore pour limiter la concurrence. À 1000 lignes/batch et 30 req/s,
    10M d'adresses nécessitent ~90 min en async vs plusieurs heures en sync.
    """
    null_results = [
        {"siret": a["siret"], "latitude": None, "longitude": None,
         "ban_score": None, "ban_result_type": None}
        for a in addresses
    ]

    # Construire le CSV en mémoire
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=["siret", "adresse_complete"])
    writer.writeheader()
    for addr in addresses:
        writer.writerow({
            "siret": addr["siret"],
            "adresse_complete": addr["adresse_complete"],
        })
    csv_bytes = buf.getvalue().encode("utf-8")

    attempt = 0
    delay = backoff
    while attempt < retries:
        try:
            resp = session.post(
                BAN_URL,
                files={"data": ("addresses.csv", csv_bytes, "text/csv")},
                data={"columns": "adresse_complete"},
                timeout=60,
            )
            if resp.status_code == 429:
                wait = int(resp.headers.get("retry-after", 5))
                logger.warning("BAN rate-limit — attente %ds", wait)
                time.sleep(wait)
                attempt += 1
                continue

            resp.raise_for_status()

            results = []
            reader = csv.DictReader(
                io.StringIO(resp.content.decode("utf-8"))
            )
            for row in reader:
                lat_str = row.get("latitude", "")
                lon_str = row.get("longitude", "")
                score_str = row.get("result_score", "")
                results.append({
                    "siret": row.get("siret", ""),
                    "latitude": float(lat_str) if lat_str else None,
                    "longitude": float(lon_str) if lon_str else None,
                    "ban_score": float(score_str) if score_str else None,
                    "ban_result_type": row.get("result_type") or None,
                    # result_id = clé d'interopérabilité BAN (ex: 75056_1234_00012)
                    # utilisée pour le croisement BDNB via batiment_adresse
                    "ban_result_id": row.get("result_id") or None,
                })
            return results

        except Exception as exc:
            attempt += 1
            if attempt < retries:
                logger.warning("Erreur BAN (%s) — retry %d/%d dans %.1fs", exc, attempt, retries, delay)
                time.sleep(delay)
                delay *= 2
            else:
                logger.warning("Échec BAN après %d tentatives : %s", retries, exc)
                return null_results

    return null_results


# ── Croisement BDNB ────────────────────────────────────────────────────────────

def lookup_bdnb(
    ban_id: str,
    session: requests.Session,
    debug: bool = False,
) -> dict | None:
    """
    Récupère les données complètes du bâtiment associé à une adresse BAN.

    Endpoint public, sans clé :
      GET /v1/bdnb/donnees/batiment_groupe_complet/adresse
        ?cle_interop_adr=eq.{ban_id}

    Note géométrie : geom_groupe est en EPSG:2154 (Lambert 93).
    On la stocke brute — l'onglet Carte utilise le lat/lon BAN (WGS84)
    pour l'affichage. En production, conversion via BigQuery ST_TRANSFORM.

    Toutes les erreurs sont catchées — l'enrichissement BDNB est best-effort.

    Production note: remplacer par une jointure BigQuery :
        JOIN bdnb_batiment_groupe_complet b ON b.cle_interop_adr = s.ban_result_id
    Une seule requête couvre l'intégralité du dataset sans appels API.
    """
    if not ban_id:
        return None

    try:
        resp = session.get(
            BDNB_URL,
            params={"cle_interop_adr": f"eq.{ban_id}"},
            timeout=10,
        )

        if debug:
            print(f"  [BDNB] ban_id={ban_id}")
            print(f"  [BDNB] status={resp.status_code} url={resp.url}")
            print(f"  [BDNB] réponse={resp.text[:400]}")

        resp.raise_for_status()
        data = resp.json()
        if not data:
            return None

        b = data[0]

        geom_geojson = None
        raw_geom = b.get("geom_groupe")
        if raw_geom:
            try:
                geom = raw_geom if isinstance(raw_geom, dict) else json.loads(raw_geom)
                geom_geojson = json.dumps(_transform_geom_to_wgs84(geom))
            except Exception:
                pass

        return {
            "bdnb_batiment_groupe_id": b.get("batiment_groupe_id"),
            "classe_bilan_dpe": b.get("classe_bilan_dpe"),
            "conso_5_usages_ep_m2": b.get("conso_5_usages_ep_m2"),
            "periode_construction": str(b["annee_construction"]) if b.get("annee_construction") else None,
            "type_batiment": b.get("usage_niveau_1_txt"),
            "geom_geojson": geom_geojson,
        }

    except Exception as exc:
        if debug:
            print(f"  [BDNB] exception : {exc}")
        return None


# ── Écriture DuckDB ────────────────────────────────────────────────────────────

_ENRICHED_COLUMNS = [
    ("nom_etablissement",               "VARCHAR"),
    ("adresse_complete",                "VARCHAR"),
    ("latitude",                        "DOUBLE"),
    ("longitude",                       "DOUBLE"),
    ("ban_score",                       "DOUBLE"),
    ("ban_result_type",                 "VARCHAR"),
    ("ban_result_id",                   "VARCHAR"),
    ("bdnb_batiment_groupe_id",         "VARCHAR"),
    ("classe_bilan_dpe",              "VARCHAR"),
    ("conso_5_usages_ep_m2",               "DOUBLE"),
    ("periode_construction",            "VARCHAR"),
    ("type_batiment",                   "VARCHAR"),
    ("geom_geojson",                    "VARCHAR"),
    ("geocoded_at",                     "TIMESTAMP"),
]


def _ensure_enriched_table(con: duckdb.DuckDBPyConnection) -> None:
    """
    Crée la table `enriched` si elle n'existe pas, ou ajoute les colonnes
    manquantes si elle a été créée lors d'une session précédente avec un
    schéma plus ancien. Permet de relancer l'enrichissement après une
    mise à jour du schéma sans perdre les données déjà traitées.
    """
    col_defs = ",\n            ".join(
        f"CAST(NULL AS {dtype}) AS {col}" for col, dtype in _ENRICHED_COLUMNS
    )
    con.execute(f"""
        CREATE TABLE IF NOT EXISTS enriched AS
        SELECT s.*, {col_defs}
        FROM sirene s
        WHERE 1=0
    """)

    # Migration : ajoute les colonnes absentes sur une table existante
    existing = {
        row[0] for row in con.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'enriched'"
        ).fetchall()
    }
    for col, dtype in _ENRICHED_COLUMNS:
        if col not in existing:
            con.execute(f"ALTER TABLE enriched ADD COLUMN {col} {dtype}")

    con.execute(
        "CREATE INDEX IF NOT EXISTS idx_enriched_latlon ON enriched(latitude, longitude)"
    )


def _write_enriched_batch(
    con: duckdb.DuckDBPyConnection,
    rows: list[dict],
) -> None:
    """
    Insère un batch de lignes enrichies dans la table `enriched`.

    INSERT simple : la requête principale filtre déjà les sirets déjà présents
    via le LEFT JOIN, donc il n'y a pas de risque de doublon à ce stade.
    L'idempotence est garantie par le filtre en amont, pas par l'upsert.
    """
    if not rows:
        return
    _ensure_enriched_table(con)

    placeholders = ", ".join(["?"] * len(rows[0]))
    cols = ", ".join(rows[0].keys())
    values = [list(r.values()) for r in rows]

    con.executemany(
        f"INSERT INTO enriched ({cols}) VALUES ({placeholders})",
        values,
    )


# ── Pipeline principal ─────────────────────────────────────────────────────────

def enrich(
    db_path: Path = DEFAULT_DB,
    sample_size: int | None = None,
    batch_size: int = BATCH_SIZE,
    min_ban_score: float = MIN_BAN_SCORE,
    filter_cp: str | None = None,
    debug: bool = False,
) -> None:
    """
    Pipeline d'enrichissement principal.

    Lit les établissements depuis la table `sirene`, géocode leurs adresses
    via l'API BAN par batches de 1000, puis enrichit avec la BDNB pour les
    résultats géocodés avec un score >= min_ban_score et un type housenumber.

    Les résultats sont écrits au fur et à mesure dans la table `enriched`
    (idempotent — relançable sans dupliquer).

    Args:
        db_path:       Chemin du fichier DuckDB.
        sample_size:   Nombre de lignes à traiter (None = tout). Utiliser
                       10 000 pour un test rapide avant un run complet.
        batch_size:    Taille des batches BAN (max 1000).
        min_ban_score: Score BAN minimum pour tenter l'enrichissement BDNB.
    """
    logger.info("Ouverture de %s...", db_path)

    limit_clause = f"LIMIT {sample_size}" if sample_size else ""
    cp_clause = "AND s.codePostalEtablissement LIKE ?" if filter_cp else ""
    cp_params = [filter_cp + "%"] if filter_cp else []

    query = f"""
        SELECT
            s.siret, s.siren,
            s.etatAdministratifEtablissement,
            s.denominationUsuelleEtablissement, s.enseigne1Etablissement,
            s.numeroVoieEtablissement, s.typeVoieEtablissement,
            s.libelleVoieEtablissement, s.codePostalEtablissement,
            s.libelleCommuneEtablissement, s.activitePrincipaleEtablissement
        FROM sirene s
        LEFT JOIN enriched e ON s.siret = e.siret
        WHERE e.siret IS NULL
        {cp_clause}
        {limit_clause}
    """

    if filter_cp:
        logger.info("Filtre code postal : %s*", filter_cp)

    total_processed = 0
    total_geocoded = 0
    total_bdnb = 0
    batch_num = 0

    with duckdb.connect(str(db_path)) as con, requests.Session() as session:
        session.headers["User-Agent"] = "sirene-pipeline/1.0"
        _ensure_enriched_table(con)

        cursor = con.cursor()
        cursor.execute(query, cp_params)
        columns = [d[0] for d in cursor.description]

        logger.info("Démarrage de l'enrichissement (batch_size=%d)", batch_size)
        if sample_size:
            logger.info("Mode échantillon : %d lignes", sample_size)

        while True:
            raw_rows = cursor.fetchmany(batch_size)
            if not raw_rows:
                break

            rows = [dict(zip(columns, r)) for r in raw_rows]

            # Construire les adresses normalisées
            for row in rows:
                row["adresse_complete"] = build_address(row)

            # Filtrer les lignes avec une adresse exploitable
            geocodable = [r for r in rows if r["adresse_complete"]]

            # Géocodage BAN
            addr_input = [
                {"siret": r["siret"], "adresse_complete": r["adresse_complete"]}
                for r in geocodable
            ]
            geo_results = geocode_batch(addr_input, session) if addr_input else []
            geo_by_siret = {g["siret"]: g for g in geo_results}

            # Assemblage des lignes enrichies
            enriched_rows = []
            now = datetime.now(timezone.utc).isoformat()

            for row in rows:
                geo = geo_by_siret.get(row["siret"], {})
                lat = geo.get("latitude")
                lon = geo.get("longitude")
                score = geo.get("ban_score")
                result_type = geo.get("ban_result_type")
                ban_id = geo.get("ban_result_id")

                bdnb = None
                if (
                    ban_id is not None
                    and score is not None
                    and score >= min_ban_score
                    and result_type == "housenumber"
                ):
                    bdnb = lookup_bdnb(ban_id, session, debug=debug)
                    if bdnb:
                        total_bdnb += 1

                enriched_rows.append({
                    "siret": row["siret"],
                    "siren": row["siren"],
                    "etatAdministratifEtablissement": row["etatAdministratifEtablissement"],
                    "numeroVoieEtablissement": row.get("numeroVoieEtablissement"),
                    "typeVoieEtablissement": row.get("typeVoieEtablissement"),
                    "libelleVoieEtablissement": row.get("libelleVoieEtablissement"),
                    "codePostalEtablissement": row.get("codePostalEtablissement"),
                    "libelleCommuneEtablissement": row.get("libelleCommuneEtablissement"),
                    "activitePrincipaleEtablissement": row.get("activitePrincipaleEtablissement"),
                    "nom_etablissement": (
                        row.get("enseigne1Etablissement")
                        or row.get("denominationUsuelleEtablissement")
                        or None
                    ),
                    "adresse_complete": row.get("adresse_complete"),
                    "latitude": lat,
                    "longitude": lon,
                    "ban_score": score,
                    "ban_result_type": result_type,
                    "ban_result_id": ban_id,
                    "bdnb_batiment_groupe_id": (bdnb or {}).get("bdnb_batiment_groupe_id"),
                    "classe_bilan_dpe": (bdnb or {}).get("classe_bilan_dpe"),
                    "conso_5_usages_ep_m2": (bdnb or {}).get("conso_5_usages_ep_m2"),
                    "periode_construction": (bdnb or {}).get("periode_construction"),
                    "type_batiment": (bdnb or {}).get("type_batiment"),
                    "geom_geojson": (bdnb or {}).get("geom_geojson"),
                    "geocoded_at": now,
                })

            _write_enriched_batch(con, enriched_rows)

            geocoded_in_batch = sum(1 for r in enriched_rows if r["latitude"] is not None)
            total_geocoded += geocoded_in_batch
            total_processed += len(rows)
            batch_num += 1

            if batch_num % 10 == 0:
                logger.info(
                    "Batch %d — %d traités, %d géocodés, %d BDNB",
                    batch_num, total_processed, total_geocoded, total_bdnb,
                )

    logger.info("\nEnrichissement terminé.")
    logger.info("  Lignes traitées   : %d", total_processed)
    logger.info(
        "  Géocodées (BAN)   : %d (%.1f%%)",
        total_geocoded, 100 * total_geocoded / max(total_processed, 1),
    )
    logger.info(
        "  Enrichies (BDNB)  : %d (%.1f%%)",
        total_bdnb, 100 * total_bdnb / max(total_processed, 1),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Enrichissement géographique et énergétique des établissements Sirene."
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=DEFAULT_DB,
        help=f"Chemin du fichier DuckDB (défaut : {DEFAULT_DB})",
    )
    parser.add_argument(
        "--sample",
        type=int,
        default=None,
        metavar="N",
        help="Traiter seulement les N premières lignes (pour tests rapides)",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=BATCH_SIZE,
        help=f"Taille des batches BAN (défaut : {BATCH_SIZE}, max 1000)",
    )
    parser.add_argument(
        "--min-score",
        type=float,
        default=MIN_BAN_SCORE,
        help=f"Score BAN minimum pour tenter l'enrichissement BDNB (défaut : {MIN_BAN_SCORE})",
    )
    parser.add_argument(
        "--cp",
        default=None,
        metavar="CODE",
        help="Filtrer par code postal ou préfixe (ex: 75004, 750)",
    )
    parser.add_argument(
        "--debug",
        action="store_true",
        help="Affiche les appels BDNB bruts (URL, status, réponse) pour diagnostiquer",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(message)s")
    enrich(
        db_path=args.db,
        sample_size=args.sample,
        batch_size=min(args.batch_size, 1000),
        min_ban_score=args.min_score,
        filter_cp=args.cp,
        debug=args.debug,
    )
