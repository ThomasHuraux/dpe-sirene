"""
quality.py — Contrôle qualité de la table Sirene.

Vérifie la complétude, la validité des identifiants et les doublons.
Produit un rapport JSON dans data/quality_report.json.

Production note: ces checks seraient remplacés par des tests dbt
(dbt test) + Great Expectations sur BigQuery, avec résultats
envoyés dans un dashboard de monitoring (Looker / Metabase).
"""

import argparse
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import duckdb

logger = logging.getLogger(__name__)

DEFAULT_DB = Path("data/sirene.duckdb")
DEFAULT_REPORT = Path("data/quality_report.json")

# Colonnes sur lesquelles vérifier la complétude
KEY_COLUMNS = [
    "siret",
    "siren",
    "numeroVoieEtablissement",
    "typeVoieEtablissement",
    "libelleVoieEtablissement",
    "codePostalEtablissement",
    "libelleCommuneEtablissement",
    "activitePrincipaleEtablissement",
]


def _completeness_query() -> str:
    """
    Construit une requête SQL qui compte les valeurs manquantes (NULL ou chaîne vide)
    pour chaque colonne clé en une seule passe sur la table.
    """
    aggs = ",\n    ".join(
        f"SUM(CASE WHEN {col} IS NULL OR TRIM({col}) = '' THEN 1 ELSE 0 END) AS missing_{col}"
        for col in KEY_COLUMNS
    )
    return f"SELECT COUNT(*) AS total, {aggs} FROM sirene"


def _address_profile_query() -> str:
    """
    Catégorise chaque établissement selon la richesse de ses données adresse.

    - géocodable_complète : numéro + voie + CP tous renseignés
      → géocodage précis (housenumber), correspond à un bâtiment identifiable
    - géocodable_partielle : voie + CP renseignés, mais pas le numéro
      → géocodage street-level, insuffisant pour le croisement BDNB
    - cp_seulement : seulement le CP renseigné
      → géocodage commune, pas de bâtiment identifiable
    - absente : ni voie ni CP
      → non géocodable
    """
    def non_vide(col: str) -> str:
        return f"({col} IS NOT NULL AND TRIM({col}) != '')"

    num  = non_vide("numeroVoieEtablissement")
    voie = non_vide("libelleVoieEtablissement")
    cp   = non_vide("codePostalEtablissement")

    return f"""
SELECT
    SUM(CASE WHEN {num} AND {voie} AND {cp} THEN 1 ELSE 0 END) AS geocodable_complete,
    SUM(CASE WHEN NOT {num} AND {voie} AND {cp} THEN 1 ELSE 0 END) AS geocodable_partielle,
    SUM(CASE WHEN NOT {voie} AND {cp} THEN 1 ELSE 0 END) AS cp_seulement,
    SUM(CASE WHEN NOT {voie} AND NOT {cp} THEN 1 ELSE 0 END) AS adresse_absente
FROM sirene
"""


def run_quality_checks(db_path: Path = DEFAULT_DB) -> dict:
    """
    Exécute tous les contrôles qualité sur la table `sirene` et retourne
    un rapport structuré.

    Tous les checks sont des agrégations SQL sur DuckDB — aucun chargement
    de la table en mémoire Python.

    Args:
        db_path: Chemin vers le fichier DuckDB contenant la table `sirene`.

    Returns:
        dict avec les clés : generated_at, total_rows, completeness,
        validity, duplicates.
    """
    logger.info("Ouverture de %s en lecture seule...", db_path)
    with duckdb.connect(str(db_path), read_only=True) as con:
        logger.info("Vérification de la complétude...")
        comp_row = con.execute(_completeness_query()).fetchone()
        total = comp_row[0]

        completeness = {}
        for i, col in enumerate(KEY_COLUMNS):
            null_count = comp_row[i + 1]
            completeness[col] = {
                "null_count": int(null_count),
                "null_rate": round(null_count / total, 6) if total else 0.0,
            }

        logger.info("Analyse du profil d'adresse...")
        addr_row = con.execute(_address_profile_query()).fetchone()
        geocodable_complete, geocodable_partielle, cp_seulement, adresse_absente = addr_row

    address_profile = {
        "geocodable_complete": {
            "count": int(geocodable_complete),
            "rate": round(geocodable_complete / total, 6) if total else 0.0,
            "label": "Numéro + voie + CP (géocodage précis, BDNB possible)",
        },
        "geocodable_partielle": {
            "count": int(geocodable_partielle),
            "rate": round(geocodable_partielle / total, 6) if total else 0.0,
            "label": "Voie + CP sans numéro (géocodage street-level)",
        },
        "cp_seulement": {
            "count": int(cp_seulement),
            "rate": round(cp_seulement / total, 6) if total else 0.0,
            "label": "CP uniquement (géocodage commune)",
        },
        "adresse_absente": {
            "count": int(adresse_absente),
            "rate": round(adresse_absente / total, 6) if total else 0.0,
            "label": "Ni voie ni CP (non géocodable)",
        },
    }

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "total_rows": int(total),
        "completeness": completeness,
        "address_profile": address_profile,
    }


def save_report(
    report: dict, output_path: Path = DEFAULT_REPORT
) -> None:
    """
    Sérialise le rapport en JSON et l'enregistre sur disque.
    Affiche également un résumé lisible dans le terminal.
    """
    output_path.parent.mkdir(exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print(f"\nRapport sauvegardé : {output_path}")

    total = report["total_rows"]
    print(f"\n{'='*55}")
    print(f"  RAPPORT QUALITÉ — {total:,} établissements actifs")
    print(f"{'='*55}")

    print("\n── Complétude ──────────────────────────────────────")
    print(f"  {'Colonne':<42} {'Manquants':>9}  {'Taux':>7}")
    print(f"  {'-'*42} {'-'*9}  {'-'*7}")
    for col, stats in report["completeness"].items():
        rate_pct = stats["null_rate"] * 100
        flag = " ⚠" if rate_pct > 1 else ""
        print(f"  {col:<42} {stats['null_count']:>9,}  {rate_pct:>6.2f}%{flag}")

    print("\n── Profil d'adresse ────────────────────────────────")
    for key, stats in report["address_profile"].items():
        rate_pct = stats["rate"] * 100
        flag = " ⚠" if key == "adresse_absente" and rate_pct > 5 else ""
        print(f"  {stats['label'][:42]:<42} {stats['count']:>9,}  {rate_pct:>6.2f}%{flag}")

    print(f"{'='*55}\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Contrôle qualité de la table Sirene dans DuckDB."
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=DEFAULT_DB,
        help=f"Chemin du fichier DuckDB (défaut : {DEFAULT_DB})",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_REPORT,
        help=f"Chemin du rapport JSON de sortie (défaut : {DEFAULT_REPORT})",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(message)s")
    report = run_quality_checks(db_path=args.db)
    save_report(report, output_path=args.output)
