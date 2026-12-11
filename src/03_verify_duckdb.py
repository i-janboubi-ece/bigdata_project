"""
03_verify_duckdb.py - Verification INDEPENDANTE des resultats du pipeline Spark.

  * moteur different (DuckDB, mono-processus) et code different (SQL reecrit a part) ;
  * lecture directe des CSV BRUTS sur S3 (ne reutilise aucune sortie intermediaire Spark).

 V1. Recalcul des medianes annuelles prix/m2 -> comparaison avec processed/final/prix_m2_annuel (Spark)
 V2. Controle "a la main" d'une vente : relecture des lignes brutes de la mutation et recalcul
 V3. Comparaison avec la statistique officielle Etalab (explore.data.gouv.fr/immobilier, fichier
     stats_dvf.csv) : medianes MENSUELLES La Rochelle, en reproduisant leur methode
     (Vente + VEFA + Adjudication, un seul logement par mutation, prix/m2 <= 100 000 EUR).
"""
import os
import sys
import time

import duckdb

BUCKET = os.getenv("BUCKET", os.getenv("KUBERNETES_NAMESPACE", "user-i-janboubi-ece"))
PREFIX = os.getenv("PREFIX", "bigdata_project")
BASE = f"s3://{BUCKET}/{PREFIX}"
RAW = f"{BASE}/raw/dvf_17300/annee=*/*.csv"
REF_URL = "https://data-pipeline-open.s3.sbg.io.cloud.ovh.net/dvf/stats_dvf.csv"
REF_S3 = f"{BASE}/reference/etalab_stats_dvf_17300.csv"

t0 = time.time()
con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute(f"SET memory_limit = '{os.getenv('DUCKDB_MEMORY_LIMIT', '2GB')}'")   # borne la RAM (pod Job : 512 Mi)
endpoint = os.environ["AWS_ENDPOINT_URL"].split("://")[-1].rstrip("/")
con.execute(f"""CREATE SECRET onyxia_s3 (TYPE s3, KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
  SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}', SESSION_TOKEN '{os.environ.get("AWS_SESSION_TOKEN", "")}',
  ENDPOINT '{endpoint}', URL_STYLE 'path', REGION 'us-east-1')""")

con.execute(f"""
CREATE TABLE raw AS SELECT DISTINCT * FROM read_csv('{RAW}', hive_partitioning = true, all_varchar = true);
CREATE TABLE lignes AS
  SELECT *, TRY_CAST(valeur_fonciere AS DOUBLE) AS vf, TRY_CAST(surface_reelle_bati AS DOUBLE) AS srb
  FROM raw WHERE TRY_CAST(valeur_fonciere AS DOUBLE) > 0;
-- un local = (parcelle, lot, type, surface, pieces) ; les lignes "nature de culture" le dupliquent
CREATE TABLE locaux AS
  SELECT DISTINCT id_mutation, id_parcelle, coalesce(lot1_numero, '') AS lot, type_local, srb,
         nombre_pieces_principales FROM lignes WHERE type_local IS NOT NULL;
CREATE TABLE mutations AS
  SELECT l.id_mutation, any_value(l.annee)::INT AS annee, any_value(substr(l.date_mutation, 1, 7)) AS mois,
         any_value(l.nature_mutation) AS nature, max(l.vf) AS vf,
         count(DISTINCT CASE WHEN x.type_local IN ('Maison', 'Appartement') THEN x END) AS n_hab,
         count(DISTINCT CASE WHEN x.type_local LIKE 'Local%' THEN x END) AS n_act,
         max(CASE WHEN x.type_local IN ('Maison', 'Appartement') THEN x.srb END) AS surface,
         max(CASE WHEN x.type_local IN ('Maison', 'Appartement') THEN x.type_local END) AS type_local
  FROM lignes l LEFT JOIN locaux x USING (id_mutation) GROUP BY l.id_mutation;
""")
n_raw = con.execute(f"SELECT count(*) FROM read_csv('{RAW}', all_varchar = true)").fetchall()[0][0]
print(f"DuckDB {duckdb.__version__} | lignes brutes lues sur S3 : {n_raw} | apres DISTINCT : "
      f"{con.execute('SELECT count(*) FROM raw').fetchall()[0][0]}")

# ------------------------------------------------------------------ V1 : Spark vs DuckDB
v1 = con.sql(f"""
WITH duck AS (
  SELECT annee, type_local AS segment, count(*) AS n, round(quantile_cont(vf / surface, 0.5)) AS med
  FROM (SELECT *, round(vf / surface, 2) AS p FROM mutations) m
  WHERE nature = 'Vente' AND n_hab = 1 AND n_act = 0 AND surface >= 9 AND p BETWEEN 1000 AND 20000
  GROUP BY ALL),
spark AS (SELECT annee, segment, nb_ventes AS n, prix_m2_median AS med
          FROM read_parquet('{BASE}/processed/final/prix_m2_annuel/*.parquet'))
SELECT d.annee, d.segment, s.n AS n_spark, d.n AS n_duckdb, s.med AS median_spark, d.med AS median_duckdb,
       CASE WHEN s.n = d.n AND abs(s.med - d.med) <= 1 THEN 'OK' ELSE 'ECART' END AS statut
FROM duck d FULL JOIN spark s USING (annee, segment) ORDER BY segment, annee""")
print("\n[V1] Medianes annuelles prix/m2 : Spark (k8s) vs DuckDB (recalcul depuis le brut)")
v1.show(max_rows=50)
ko = con.sql("SELECT count(*) FROM v1 WHERE statut <> 'OK'").fetchall()[0][0]
print(f"[V1] {'OK' if ko == 0 else 'ECHEC'} : {ko} ecart(s) sur {con.sql('SELECT count(*) FROM v1').fetchall()[0][0]} lignes")

# ------------------------------------------------------------------ V2 : controle manuel d'une vente
ex = con.execute(f"""SELECT id_mutation, annee, segment, valeur_fonciere, surface_reelle_bati, prix_m2
                FROM read_parquet('{BASE}/processed/clean/dvf_ventes_mono_logement/*/*.parquet', hive_partitioning = true)
                WHERE annee = 2025 AND segment = 'Appartement' ORDER BY id_mutation LIMIT 1""").fetchall()[0]
print(f"\n[V2] Vente controlee : {ex[0]} ({ex[2]}, {ex[1]}) -> dataset clean : {ex[3]:.0f} EUR / {ex[4]} m2 = {ex[5]} EUR/m2")
con.sql(f"""SELECT date_mutation, nature_mutation, valeur_fonciere, type_local, surface_reelle_bati,
                   nombre_pieces_principales AS pieces, lot1_numero, adresse_nom_voie
            FROM raw WHERE id_mutation = '{ex[0]}'""").show()
print(f"[V2] Recalcul manuel : {ex[3]:.0f} / {ex[4]} = {ex[3] / ex[4]:.2f} EUR/m2 "
      f"-> {'OK' if abs(ex[3] / ex[4] - ex[5]) < 0.01 else 'ECART'}")

# ------------------------------------------------------------------ V3 : statistique officielle Etalab
try:
    con.execute(f"SELECT 1 FROM read_csv('{REF_S3}') LIMIT 1").fetchall()[0]
except Exception:   # 1re execution : extrait La Rochelle du fichier national (270 Mo) et le depose sur S3
    print(f"\n[V3] Telechargement de la reference officielle {REF_URL} (extrait code_geo = 17300)")
    con.execute(f"COPY (SELECT * FROM read_csv('{REF_URL}', all_varchar = true, ignore_errors = true) WHERE code_geo = '17300') TO '{REF_S3}' (HEADER)")  # ignore_errors : lignes EPCI mal echappees dans le fichier officiel
v3 = con.sql(f"""
WITH ref AS (SELECT annee_mois AS mois, nb_ventes_appartement::INT AS n_ref, med_prix_m2_appartement::DOUBLE AS med_ref
             FROM read_csv('{REF_S3}', all_varchar = true)),
duck AS (SELECT mois, count(*) AS n_duck, quantile_cont(vf / surface, 0.5) AS med_duck FROM mutations
         WHERE nature IN ('Vente', 'Vente en l''état futur d''achèvement', 'Adjudication') AND type_local = 'Appartement'
           AND n_hab = 1 AND n_act = 0 AND surface > 0 AND vf / surface <= 100000 GROUP BY mois)
SELECT mois, n_ref, n_duck, round(med_ref) AS med_ref, round(med_duck) AS med_duck,
       round(100 * (med_duck / med_ref - 1), 2) AS ecart_med_pct
FROM ref JOIN duck USING (mois) ORDER BY mois""")
print("\n[V3] Appartements, La Rochelle : mediane mensuelle officielle Etalab vs recalcul DuckDB")
v3.show(max_rows=12)
con.sql("""SELECT count(*) AS mois_compares, sum((n_ref = n_duck)::INT) AS nb_identiques,
                  sum((abs(ecart_med_pct) <= 1)::INT) AS mediane_a_1pct, round(avg(abs(ecart_med_pct)), 2) AS ecart_abs_moyen_pct,
                  max(abs(ecart_med_pct)) AS ecart_max_pct FROM v3""").show()
print(f"Temps total verification : {time.time() - t0:.1f} s")
sys.exit(0 if ko == 0 else 1)
