"""
ingest.py — Chargement et filtrage du fichier StockEtablissement (Sirene INSEE).

Charge le CSV (~10 Go) via DuckDB en streaming, filtre les établissements actifs
et ne conserve que les 9 colonnes utiles. Résultat : table `sirene` dans data/sirene.duckdb.

Production : remplacer DuckDB par BigQuery.
Le pattern CREATE TABLE AS SELECT mappe directement sur BigQuery LOAD DATA depuis GCS,
piloté par un DAG Airflow.
"""

import argparse
import logging
import time
from pathlib import Path

import duckdb

logger = logging.getLogger(__name__)

DATA_DIR = Path("data")
DEFAULT_DB = DATA_DIR / "sirene.duckdb"
DEFAULT_CSV = DATA_DIR / "StockEtablissement_utf8.csv"

INSEE_DOWNLOAD_URL = (
    "https://www.data.gouv.fr/fr/datasets/"
    "base-sirene-des-entreprises-et-de-leurs-etablissements-siren-siret/"
)

COLUMNS = [
    "siret",
    "siren",
    "etatAdministratifEtablissement",
    "denominationUsuelleEtablissement",
    "enseigne1Etablissement",
    "numeroVoieEtablissement",
    "typeVoieEtablissement",
    "libelleVoieEtablissement",
    "codePostalEtablissement",
    "libelleCommuneEtablissement",
    "activitePrincipaleEtablissement",
]


def get_csv_path(csv_path: Path = DEFAULT_CSV) -> Path:
    """
    Vérifie que le fichier CSV Sirene est présent.

    Raises:
        FileNotFoundError: si le fichier est absent, avec les instructions de téléchargement.
    """
    if not csv_path.exists():
        raise FileNotFoundError(
            f"Fichier CSV introuvable : {csv_path}\n"
            f"Téléchargez StockEtablissement_utf8.zip depuis :\n"
            f"  {INSEE_DOWNLOAD_URL}\n"
            f"Décompressez et placez le CSV dans : {DATA_DIR}/"
        )
    return csv_path


def _build_ingest_sql(csv_path: Path) -> str:
    """
    Construit le SQL CREATE TABLE AS SELECT pour l'ingest.

    Utilise types= (pas columns=) pour surcharger uniquement siret, siren et
    codePostalEtablissement en VARCHAR et laisser DuckDB auto-détecter les ~90
    autres colonnes. columns= exige de lister TOUTES les colonnes du fichier —
    ce qui provoque une erreur de sniffing si on n'en liste qu'une partie.

    Le filtre WHERE est appliqué à la volée — DuckDB ne matérialise jamais
    les lignes inactives en mémoire.
    """
    select_cols = ",\n    ".join(
        f"CAST({col} AS VARCHAR) AS {col}" for col in COLUMNS
    )

    # Colonnes qui doivent rester VARCHAR (zéros significatifs ou codes)
    varchar_overrides = (
        "{'siret': 'VARCHAR', 'siren': 'VARCHAR', "
        "'codePostalEtablissement': 'VARCHAR'}"
    )

    return f"""
CREATE OR REPLACE TABLE sirene AS
SELECT
    {select_cols}
FROM read_csv(
    '{csv_path}',
    delim=',',
    header=true,
    types={varchar_overrides},
    ignore_errors=true,
    null_padding=true
)
WHERE etatAdministratifEtablissement = 'A';
"""


def ingest(
    csv_path: Path = DEFAULT_CSV,
    db_path: Path = DEFAULT_DB,
    memory_limit: str = "4GB",
    threads: int = 4,
) -> None:
    """
    Charge StockEtablissement en streaming dans DuckDB.

    Filtre les établissements actifs (etatAdministratifEtablissement = 'A')
    et ne conserve que les 9 colonnes utiles. La table résultante `sirene`
    est persistée dans db_path.

    Args:
        csv_path:     Chemin vers le CSV Sirene.
        db_path:      Chemin du fichier DuckDB de sortie.
        memory_limit: Limite mémoire DuckDB (ex. "4GB").
        threads:      Nombre de threads DuckDB.

    Production note: remplacer par BigQuery LOAD DATA depuis GCS,
    déclenché par un DAG Airflow avec sensors sur l'arrivée du fichier.
    """
    csv_path = get_csv_path(csv_path)
    DATA_DIR.mkdir(exist_ok=True)

    logger.info("Connexion à DuckDB : %s", db_path)
    with duckdb.connect(str(db_path)) as con:
        con.execute(f"PRAGMA memory_limit='{memory_limit}'")
        con.execute(f"PRAGMA threads={threads}")

        sql = _build_ingest_sql(csv_path)
        logger.info("Lancement du chargement depuis : %s", csv_path)
        logger.info("(opération longue — 10 à 20 min pour un fichier 4-5 Go)")

        t0 = time.time()
        con.execute(sql)
        elapsed = time.time() - t0

        count = con.execute("SELECT COUNT(*) FROM sirene").fetchone()[0]
        logger.info("Chargement terminé en %.0fs", elapsed)
        logger.info("Lignes chargées (établissements actifs) : %d", count)

        logger.info("Création des index...")
        con.execute("CREATE INDEX IF NOT EXISTS idx_siret ON sirene(siret)")
        con.execute(
            "CREATE INDEX IF NOT EXISTS idx_cp ON sirene(codePostalEtablissement)"
        )

    logger.info("Base DuckDB disponible : %s", db_path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Ingest du fichier StockEtablissement Sirene dans DuckDB."
    )
    parser.add_argument(
        "--csv",
        type=Path,
        default=DEFAULT_CSV,
        help=f"Chemin vers le CSV Sirene (défaut : {DEFAULT_CSV})",
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=DEFAULT_DB,
        help=f"Chemin du fichier DuckDB de sortie (défaut : {DEFAULT_DB})",
    )
    parser.add_argument(
        "--memory-limit",
        default="4GB",
        help="Limite mémoire DuckDB (défaut : 4GB)",
    )
    parser.add_argument(
        "--threads",
        type=int,
        default=4,
        help="Nombre de threads DuckDB (défaut : 4)",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(message)s")
    ingest(
        csv_path=args.csv,
        db_path=args.db,
        memory_limit=args.memory_limit,
        threads=args.threads,
    )
