"""
04_benchmark.py - Mesures pour justifier les choix techniques (alternatives considerees).
Meme calcul (brut -> medianes annuelles prix/m2) execute par plusieurs moteurs, 3 repetitions,
on garde la mediane des temps. Spark (local / Kubernetes) est mesure par run_benchmark_spark.sh.
"""
import glob
import json
import os
import statistics
import subprocess
import time

import duckdb
import pandas as pd

BUCKET = os.getenv("BUCKET", os.getenv("KUBERNETES_NAMESPACE", "user-i-janboubi-ece"))
BASE = f"s3://{BUCKET}/{os.getenv('PREFIX', 'bigdata_project')}"
LOCAL = "/tmp/bigdata_project/raw"
if not glob.glob(f"{LOCAL}/annee=*/*.csv"):
    subprocess.run(["aws", "s3", "cp", "--recursive", "--only-show-errors", f"{BASE}/raw/dvf_17300/", LOCAL], check=True)


def bench(fn, n=3):
    ts = []
    for _ in range(n):
        t = time.perf_counter(); out = fn(); ts.append(time.perf_counter() - t)
    return round(statistics.median(ts), 3), out


def pandas_pipeline():
    files = sorted(glob.glob(f"{LOCAL}/annee=*/*.csv"))
    df = pd.concat([pd.read_csv(f, dtype=str).assign(annee=int(f.split("annee=")[1][:4])) for f in files])
    df = df.drop_duplicates()
    df["vf"] = pd.to_numeric(df.valeur_fonciere, errors="coerce")
    df["srb"] = pd.to_numeric(df.surface_reelle_bati, errors="coerce")
    v = df[(df.nature_mutation == "Vente") & (df.vf > 0)]
    loc = v[v.type_local.notna()].drop_duplicates(
        ["id_mutation", "id_parcelle", "lot1_numero", "type_local", "srb", "nombre_pieces_principales"])
    hab = loc[loc.type_local.isin(["Maison", "Appartement"])]
    g = hab.groupby("id_mutation").agg(n_hab=("type_local", "size"), surface=("srb", "max"), type_local=("type_local", "max"))
    act = loc[loc.type_local.str.startswith("Local")].groupby("id_mutation").size().rename("n_act")
    m = v.groupby("id_mutation").agg(annee=("annee", "first"), vf=("vf", "max")).join(g, how="inner").join(act)
    m = m[(m.n_hab == 1) & (m.n_act.isna()) & (m.surface >= 9)].copy()
    m["p"] = (m.vf / m.surface).round(2)
    m = m[m.p.between(1000, 20000)]
    return m.groupby(["annee", "type_local"]).p.agg(n="size", med="median").round().reset_index()


con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
ep = os.environ["AWS_ENDPOINT_URL"].split("://")[-1].rstrip("/")
con.execute(f"""CREATE SECRET s3 (TYPE s3, KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}', SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}',
               SESSION_TOKEN '{os.environ.get("AWS_SESSION_TOKEN", "")}', ENDPOINT '{ep}', URL_STYLE 'path', REGION 'us-east-1')""")
SQL = """
WITH raw AS (SELECT DISTINCT * FROM read_csv('{src}', hive_partitioning = true, all_varchar = true)),
l AS (SELECT *, TRY_CAST(valeur_fonciere AS DOUBLE) vf, TRY_CAST(surface_reelle_bati AS DOUBLE) srb FROM raw
      WHERE nature_mutation = 'Vente' AND TRY_CAST(valeur_fonciere AS DOUBLE) > 0),
x AS (SELECT DISTINCT id_mutation, id_parcelle, coalesce(lot1_numero, '') lot, type_local, srb, nombre_pieces_principales
      FROM l WHERE type_local IS NOT NULL),
a AS (SELECT id_mutation, count(*) FILTER (type_local IN ('Maison','Appartement')) n_hab,
             count(*) FILTER (type_local LIKE 'Local%') n_act,
             max(srb) FILTER (type_local IN ('Maison','Appartement')) surface,
             max(type_local) FILTER (type_local IN ('Maison','Appartement')) type_local FROM x GROUP BY 1),
m AS (SELECT id_mutation, any_value(annee)::INT annee, max(vf) vf FROM l GROUP BY 1),
v AS (SELECT annee, type_local, round(vf / surface, 2) p FROM m JOIN a USING (id_mutation)
      WHERE n_hab = 1 AND n_act = 0 AND surface >= 9)
SELECT annee, type_local, count(*) n, round(median(p)) med FROM v WHERE p BETWEEN 1000 AND 20000 GROUP BY ALL ORDER BY ALL"""

res = {}
res["pandas_csv_local"], ref = bench(pandas_pipeline)
res["duckdb_csv_local"], d1 = bench(lambda: con.sql(SQL.format(src=f"{LOCAL}/annee=*/*.csv")).df())
res["duckdb_csv_s3"], d2 = bench(lambda: con.sql(SQL.format(src=f"{BASE}/raw/dvf_17300/annee=*/*.csv")).df())
# format : agregat final directement sur le Parquet nettoye (colonnes utiles seulement) vs CSV brut
res["duckdb_parquet_clean_s3"], _ = bench(lambda: con.sql(f"""SELECT annee, segment, count(*) n, round(median(prix_m2)) med
    FROM read_parquet('{BASE}/processed/clean/dvf_ventes_mono_logement/*/*.parquet', hive_partitioning = true)
    GROUP BY ALL""").df())

same = (ref.sort_values(["annee", "type_local"]).reset_index(drop=True).values.tolist()
        == d1.sort_values(["annee", "type_local"]).reset_index(drop=True).values.tolist())
sizes = {}
for name, prefix in [("raw_csv", "raw/dvf_17300/"), ("clean_parquet", "processed/clean/dvf_ventes_mono_logement/"),
                     ("final", "processed/final/")]:
    out = subprocess.run(["aws", "s3", "ls", "--recursive", f"{BASE}/{prefix}"], capture_output=True, text=True).stdout
    files = [l.split() for l in out.splitlines() if l.strip() and not l.endswith("_SUCCESS")]
    sizes[name] = {"fichiers": len(files), "octets": sum(int(f[2]) for f in files)}

print("Temps (mediane de 3 executions, secondes) :")
for k, v in res.items():
    print(f"  {k:<26} {v:>8.3f}")
print(f"pandas et DuckDB donnent exactement le meme resultat : {same}")
print("Volumetrie S3 :", json.dumps(sizes))
print(ref.to_string(index=False))
report = {"timings_s": res, "pandas_equals_duckdb": same, "s3_sizes": sizes,
          "date_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
con.execute(f"COPY (SELECT '{json.dumps(report)}' AS json) TO '{BASE}/processed/benchmarks/bench_python_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json' (FORMAT csv, HEADER false, QUOTE '')")
