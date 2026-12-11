# Prix de l'immobilier à La Rochelle 2021-2025 (DVF) — projet Framework Big Data

**Auteurs** : JANBOUBI Ismaïl — CHABBA Ayoub 

## Prérequis
- Service Onyxia **vscode-pyspark** (image `inseefrlab/onyxia-vscode-pyspark:py3.14.7-spark4.3.0` : Spark 4.3, DuckDB 2.0, pandas, aws-cli, kubectl) avec le rôle Kubernetes activé (création de pods dans le namespace).
- Variables S3 injectées par Onyxia : `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_ENDPOINT_URL`.
- Accès Internet sortant depuis le pod (files.data.gouv.fr, extension DuckDB httpfs).

## Dataset
- **Nom** : Demandes de valeurs foncières géolocalisées (DVF, DGFiP / Etalab), commune de La Rochelle (INSEE 17300), années 2021 à 2025.
- **URL** : `https://files.data.gouv.fr/geo-dvf/latest/csv/<année>/communes/17/17300.csv` — page : https://www.data.gouv.fr/fr/datasets/demandes-de-valeurs-foncieres-geolocalisees/
- **Licence** : Licence Ouverte / Open Licence 2.0 (Etalab).
- **Téléchargement** : 09/12/2026 (horodatage UTC et sha256 de chaque fichier dans `_MANIFEST.txt`).
- **Taille** : 5 CSV, **3 975 685 octets (3,98 Mo)**, 22 419 lignes, 41 colonnes.
- Référence externe utilisée uniquement pour la vérification : statistiques DVF officielles d'Etalab (`stats_dvf.csv`, extrait La Rochelle).

## Problématique
Comment le prix médian au m² des appartements et des maisons anciens a-t-il évolué à La Rochelle entre 2021 et 2025, et quels secteurs cadastraux sont les plus chers ? Le pipeline produit un indicateur annuel par type de bien et un classement des sections, recalculés et vérifiés de façon indépendante.

## Chemins S3 (bucket `user-i-janboubi-ece`, préfixe `bigdata_project/`)
| Zone | Chemin |
|---|---|
| Brut — **bronze** | `s3://user-i-janboubi-ece/bigdata_project/raw/dvf_17300/annee=YYYY/dvf_17300_YYYY.csv` + `_MANIFEST.txt` |
| Nettoyé — **silver** | `s3://user-i-janboubi-ece/bigdata_project/processed/clean/dvf_ventes_mono_logement/annee=YYYY/` (Parquet) |
| Final — **gold** | `s3://user-i-janboubi-ece/bigdata_project/processed/final/{prix_m2_annuel,prix_m2_sections}/` (Parquet) et `.../final/csv/` |
| Qualité / mesures | `.../processed/quality/run=<RUN_ID>/quality_report.json`, `.../processed/benchmarks/` |
| Référence | `s3://user-i-janboubi-ece/bigdata_project/reference/etalab_stats_dvf_17300.csv` |

## Reproduction (terminal du service vscode-pyspark)
```bash
git clone https://github.com/i-janboubi-ece/bigdata_project.git && cd bigdata_project
export BUCKET=user-i-janboubi-ece      # ou votre propre bucket Onyxia
./src/01_ingest.sh                     # 1. télécharge 2021-2025, vérifie 1-5 Mo, dépose sur S3 raw/
./src/run_spark_k8s.sh                 # 2. Spark : driver dans le pod, exécuteur = pod Kubernetes (~80 s)
python src/03_verify_duckdb.py         # 3. vérification indépendante (code retour 0 si Spark == DuckDB)
./src/run_verify_job.sh                # 3 bis. même vérification lancée comme Job Kubernetes (k8s/verify-job.yaml)
python src/04_benchmark.py             # 4. mesures pandas / DuckDB, CSV vs Parquet
```
**Reprise après erreur** : chaque étape lit ses entrées sur S3 et écrit en mode *overwrite* ; il suffit de relancer l'étape qui a échoué, sans nettoyage. Exécuteur bloqué ou en erreur : `kubectl delete pods -l spark-role=executor` puis relancer l'étape 2. Erreur 403 S3 : les jetons Onyxia ont expiré, redémarrer le service. Réglages (variables d'environnement de `run_spark_k8s.sh`) : `EXECUTORS`, `EXECUTOR_MEMORY`, `EXECUTOR_OVERHEAD` (tenir dans `onyxia-quota`). `src/run_benchmark_spark.sh` documente une alternative écartée (Spark local) : il fait redémarrer le conteneur VSCode, ne pas le lancer. Traces d'exécution : `evidence/logs/`, captures : `evidence/`.
