# Pipeline Sirene

Pipeline de traitement des données **Sirene** (StockEtablissement INSEE) : ingestion, contrôle qualité, enrichissement géographique et énergétique, dashboard interactif et API REST.

**Stack :** Python · DuckDB · Streamlit · FastAPI · API BAN · API BDNB

---

## Vue d'ensemble

Ce projet implémente un pipeline complet de valorisation de la base Sirene (registre national des entreprises françaises, ~12 millions d'établissements) :

1. **Ingestion** — chargement du CSV INSEE en streaming vers DuckDB, filtrage des établissements actifs
2. **Contrôle qualité** — vérification de complétude, formats SIRET/SIREN, détection de doublons
3. **Enrichissement géographique** — géocodage via l'[API BAN](https://api-adresse.data.gouv.fr/) (Bureau Adresses Nationales)
4. **Enrichissement énergétique** — croisement avec la [BDNB](https://bdnb.io/) (Base de Données Nationales des Bâtiments) pour récupérer DPE, classe énergie et période de construction
5. **Dashboard** — interface Streamlit avec 4 onglets : qualité, enrichissement, exploration et carte interactive
6. **API REST** — serveur FastAPI exposant les données enrichies

---

## Prérequis

- Python 3.11+
- ~10 Go d'espace disque libre (CSV source + DuckDB)
- Accès Internet (APIs BAN et BDNB, gratuites et sans authentification)

---

## Installation

```bash
# Cloner le repo
git clone <repo-url>
cd sirene-pipeline

# Créer l'environnement virtuel
python -m venv .venv
source .venv/bin/activate      # Linux/macOS
# .venv\Scripts\activate       # Windows

# Installer les dépendances
pip install -r requirements.txt

# Créer le répertoire data/
mkdir -p data
```

---

## Téléchargement de la donnée source

1. Aller sur la page officielle INSEE :
   https://www.data.gouv.fr/fr/datasets/base-sirene-des-entreprises-et-de-leurs-etablissements-siren-siret/

2. Télécharger le fichier **StockEtablissement_utf8.zip** (section "Fichiers")

3. Décompresser et placer le CSV dans le répertoire `data/` :
   ```
   data/StockEtablissement_utf8.csv   (~4-5 Go)
   ```

---

## Lancement du pipeline

Les étapes sont indépendantes et doivent être exécutées dans l'ordre.

### 1. Ingestion

```bash
python ingest.py
```

Charge le CSV en streaming via DuckDB, filtre les établissements actifs et
crée la table `sirene` dans `data/sirene.duckdb`.

Durée estimée : **10-20 min** selon le disque et la RAM disponibles.

Options :
```
--csv PATH          Chemin vers le CSV (défaut : data/StockEtablissement_utf8.csv)
--db PATH           Chemin de la base DuckDB (défaut : data/sirene.duckdb)
--memory-limit STR  Limite mémoire DuckDB (défaut : 4GB)
```

### 2. Contrôle qualité

```bash
python quality.py
```

Vérifie la complétude, les formats SIRET/SIREN et les doublons.
Produit `data/quality_report.json` et affiche un résumé dans le terminal.

Durée estimée : **1-3 min**.

Options :
```
--db PATH       Base DuckDB source (défaut : data/sirene.duckdb)
--output PATH   Rapport JSON de sortie (défaut : data/quality_report.json)
```

### 3. Enrichissement

```bash
# Démonstration rapide (recommandé en premier)
python enrich.py --sample 10000

# Run complet (plusieurs heures — limité par les APIs externes)
python enrich.py
```

Géocode les adresses via l'API BAN, puis croise avec la BDNB pour les
caractéristiques énergétiques (DPE, classe énergie, période de construction).

L'opération est **idempotente** : elle peut être relancée sans créer de doublons
(reprend là où elle s'est arrêtée).

Options :
```
--db PATH          Base DuckDB (défaut : data/sirene.duckdb)
--sample N         Traiter seulement les N premières lignes
--batch-size N     Taille des batches BAN (défaut : 1000, max : 1000)
--min-score FLOAT  Score BAN minimum pour tenter BDNB (défaut : 0.6)
```

### 4. Dashboard Streamlit

```bash
streamlit run app.py
```

Ouvre http://localhost:8501 dans le navigateur.

Le dashboard fonctionne même si `enrich.py` n'a pas encore tourné :
l'onglet Enrichissement affiche un message d'attente, l'onglet Exploration
bascule sur la table `sirene` brute.

### 5. API REST (optionnel)

```bash
uvicorn serve:app --reload
```

Ouvre http://localhost:8000/docs pour la documentation interactive (Swagger UI).

Endpoints disponibles :
- `GET /stats` — statistiques globales
- `GET /etablissements` — liste paginée avec filtres
- `GET /etablissements/{siret}` — détail d'un établissement
- `GET /export` — export CSV ou JSON
- `GET /health` — état du service

---

## Structure du projet

```
sirene-pipeline/
├── data/                              # Gitignored — données locales
│   ├── StockEtablissement_utf8.csv    # Source INSEE (~4-5 Go)
│   ├── sirene.duckdb                  # Base DuckDB (après ingest)
│   └── quality_report.json           # Rapport qualité (après quality)
├── ingest.py                          # Étape 1 : chargement Sirene
├── quality.py                         # Étape 2 : contrôle qualité
├── enrich.py                          # Étape 3 : géocodage + BDNB
├── app.py                             # Dashboard Streamlit
├── serve.py                           # API REST FastAPI
├── naf_labels.py                      # Référentiel codes NAF
├── requirements.txt
└── README.md
```

---

## Architecture cible en production

| Composant | POC (local) | Production |
|---|---|---|
| **Stockage** | DuckDB (fichier local) | BigQuery (dataset partitionné par département) |
| **Ingestion** | `read_csv()` DuckDB | Airflow DAG → dépôt GCS → `LOAD DATA` BigQuery |
| **Contrôle qualité** | Python + SQL custom | dbt tests + Great Expectations, alertes Slack |
| **Géocodage** | BAN API sync, batches 1k | addok self-hosted ou Géoplateforme bulk (async, httpx + asyncio) |
| **BDNB** | API REST par adresse | Dump PostGIS complet dans BigQuery, jointure `ST_WITHIN()` sur tout le dataset |
| **Dashboard** | Streamlit (mono-user) | Metabase ou Looker Studio connecté à BigQuery |
| **Orchestration** | CLI manuel | Cloud Composer (Airflow managé GCP) |
| **Monitoring** | stdout | Cloud Monitoring + alertes PagerDuty |

---

## Vérification rapide

```bash
# Vérifier l'ingest
python -c "
import duckdb
con = duckdb.connect('data/sirene.duckdb', read_only=True)
print('Lignes sirene:', con.execute('SELECT COUNT(*) FROM sirene').fetchone()[0])
"

# Vérifier l'enrichissement
python -c "
import duckdb
con = duckdb.connect('data/sirene.duckdb', read_only=True)
print(con.execute('SELECT dpe_classe_energie, COUNT(*) FROM enriched GROUP BY 1 ORDER BY 1').fetchall())
"
```

---

## Licence

[MIT](https://choosealicense.com/licenses/mit/)
