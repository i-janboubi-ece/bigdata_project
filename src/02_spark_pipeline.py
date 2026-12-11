"""
02_spark_pipeline.py - Pipeline PySpark (driver dans le pod VSCode, executeurs = pods Kubernetes)

RAW (CSV, S3)  ->  CLEAN (Parquet partitionne par annee, S3)  ->  FINAL (indicateurs, S3)

Question : comment le prix median au m2 des logements anciens (appartements, maisons) a-t-il evolue
a La Rochelle entre 2021 et 2025, et quels secteurs cadastraux sont les plus chers ?
"""
import argparse
import json
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window, functions as F

p = argparse.ArgumentParser()
p.add_argument("--bucket", default=os.getenv("BUCKET", os.getenv("KUBERNETES_NAMESPACE", "user-i-janboubi-ece")))
p.add_argument("--prefix", default=os.getenv("PREFIX", "bigdata_project"))
p.add_argument("--commune", default="17300")
p.add_argument("--out-prefix", default=None, help="prefixe de sortie (benchmarks) ; defaut = --prefix")
p.add_argument("--prix-min", type=float, default=1000.0)    # EUR/m2, bornes de plausibilite
p.add_argument("--prix-max", type=float, default=20000.0)
p.add_argument("--surface-min", type=float, default=9.0)    # m2, surface minimale d'un logement decent
p.add_argument("--min-ventes-section", type=int, default=30)
args = p.parse_args()

BASE = f"s3a://{args.bucket}/{args.prefix}"
RAW = f"{BASE}/raw/dvf_{args.commune}/"
OUT = f"s3a://{args.bucket}/{args.out_prefix or args.prefix}"
CLEAN = f"{OUT}/processed/clean/dvf_ventes_mono_logement"
FINAL = f"{OUT}/processed/final"
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

# --- Session Spark : S3 (SeaweedFS Onyxia) configure a partir des variables d'environnement du pod
b = SparkSession.builder.appName(f"dvf-larochelle-{RUN_ID}")
if os.getenv("AWS_ENDPOINT_URL"):
    b = (b.config("spark.hadoop.fs.s3a.endpoint", os.environ["AWS_ENDPOINT_URL"].rstrip("/"))
          .config("spark.hadoop.fs.s3a.path.style.access", "true")
          .config("spark.hadoop.fs.s3a.endpoint.region", os.getenv("AWS_DEFAULT_REGION", "us-east-1"))
          .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                  "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
          .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
          .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
          .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", "")))
spark = b.getOrCreate()
spark.sparkContext.setLogLevel("WARN")
timings, quality = {}, []
t_start = time.time()


def step(name, t0):
    timings[name] = round(time.time() - t0, 2)
    print(f"[{datetime.now(timezone.utc):%H:%M:%S}Z] {name:<28} {timings[name]:>7.2f} s", flush=True)
    return time.time()


def q(rule, before, after, example=None):
    quality.append({"regle": rule, "lignes_avant": before, "lignes_apres": after,
                    "lignes_affectees": before - after, "exemple": example})
    print(f"   - {rule:<62} {before:>6} -> {after:>6}  (-{before - after})", flush=True)


t = time.time()
# ---------------------------------------------------------------- 1. LECTURE RAW
raw = (spark.read.option("header", True).option("inferSchema", False)
       .option("encoding", "UTF-8").csv(RAW))                       # partition annee=YYYY decouverte
n_raw = raw.count()
print(f"Lignes brutes : {n_raw}  |  colonnes : {len(raw.columns)}  |  executeurs : "
      f"{spark.sparkContext.getConf().get('spark.master')}")
t = step("lecture_raw_csv", t)

# ---------------------------------------------------------------- 2. NETTOYAGE LIGNE A LIGNE
df = raw.dropDuplicates()
n1 = df.count(); q("Doublons exacts supprimes", n_raw, n1)

df = (df.withColumn("valeur_fonciere", F.col("valeur_fonciere").cast("double"))
        .withColumn("surface_reelle_bati", F.col("surface_reelle_bati").cast("double"))
        .withColumn("nombre_pieces_principales", F.col("nombre_pieces_principales").cast("int"))
        .withColumn("longitude", F.col("longitude").cast("double"))
        .withColumn("latitude", F.col("latitude").cast("double"))
        .withColumn("date_mutation", F.to_date("date_mutation", "yyyy-MM-dd"))
        .withColumn("annee", F.col("annee").cast("int")))

df = df.filter(F.col("nature_mutation") == "Vente")
n2 = df.count(); q("Natures hors Vente (VEFA, echange, adjudication, terrain a batir)", n1, n2)

df = df.filter(F.col("valeur_fonciere").isNotNull() & (F.col("valeur_fonciere") > 0))
n3 = df.count(); q("Valeur fonciere manquante ou nulle", n2, n3)
df = df.cache()
t = step("nettoyage_lignes", t)

# ---------------------------------------------------------------- 3. NIVEAU MUTATION
# Une mutation = plusieurs lignes (1 par parcelle x local x nature de culture), valeur repetee.
# Un "local" est identifie par sa parcelle, son lot, son type, sa surface et son nb de pieces.
local_key = F.concat_ws("|", "id_parcelle", F.coalesce("lot1_numero", F.lit("")), "type_local",
                        F.col("surface_reelle_bati").cast("string"),
                        F.col("nombre_pieces_principales").cast("string"))
hab = F.col("type_local").isin("Maison", "Appartement")
mut = (df.groupBy("id_mutation").agg(
        F.first("annee").alias("annee"),
        F.first("date_mutation").alias("date_mutation"),
        F.first("nature_mutation").alias("nature_mutation"),
        F.max("valeur_fonciere").alias("valeur_fonciere"),
        F.countDistinct("valeur_fonciere").alias("nb_valeurs"),
        F.countDistinct(F.when(F.col("type_local") == "Appartement", local_key)).alias("nb_appartements"),
        F.countDistinct(F.when(F.col("type_local") == "Maison", local_key)).alias("nb_maisons"),
        F.countDistinct(F.when(F.col("type_local").startswith("Local"), local_key)).alias("nb_locaux_activite"),
        F.countDistinct(F.when(F.col("type_local") == "Dépendance", local_key)).alias("nb_dependances"),
        F.max(F.when(hab, F.col("type_local"))).alias("type_local"),
        F.max(F.when(hab, F.col("surface_reelle_bati"))).alias("surface_reelle_bati"),
        F.max(F.when(hab, F.col("nombre_pieces_principales"))).alias("nombre_pieces"),
        F.first(F.when(hab, F.substring("id_parcelle", 6, 5)), ignorenulls=True).alias("section"),
        F.first(F.when(hab, F.col("adresse_nom_voie")), ignorenulls=True).alias("voie"),
        F.avg("longitude").alias("longitude"), F.avg("latitude").alias("latitude"))
       .cache())
n_mut = mut.count()
print(f"Mutations (ventes) distinctes : {n_mut}")
t = step("agregation_mutations", t)

m = mut.filter((F.col("nb_appartements") + F.col("nb_maisons")) >= 1)
n4 = m.count(); q("[mutations] sans aucun logement (terrain, garage, commerce seul)", n_mut, n4)
m = m.filter(((F.col("nb_appartements") + F.col("nb_maisons")) == 1) & (F.col("nb_locaux_activite") == 0))
n5 = m.count(); q("[mutations] multi-logements ou avec local d'activite", n4, n5)
m = m.filter(F.col("surface_reelle_bati") >= args.surface_min)
n6 = m.count(); q(f"[mutations] surface bati manquante ou < {args.surface_min:.0f} m2", n5, n6)
m = (m.withColumn("prix_m2", F.round(F.col("valeur_fonciere") / F.col("surface_reelle_bati"), 2))
      .withColumn("segment", F.col("type_local")))
ex = m.filter((F.col("prix_m2") < args.prix_min) | (F.col("prix_m2") > args.prix_max)) \
      .orderBy(F.desc("prix_m2")).select("id_mutation", "valeur_fonciere", "surface_reelle_bati", "prix_m2").first()
m = m.filter(F.col("prix_m2").between(args.prix_min, args.prix_max))
n7 = m.count(); q(f"[mutations] prix/m2 hors [{args.prix_min:.0f} ; {args.prix_max:.0f}]", n6, n7,
                  ex.asDict() if ex else None)
n8 = n7
t = step("filtres_mutations", t)
m = m.cache(); m.count(); df.unpersist(); mut.unpersist()   # libere la memoire (executeur de 624 Mi)

clean = m.select("id_mutation", "annee", "date_mutation", "segment", "type_local", "nature_mutation",
                 "valeur_fonciere", "surface_reelle_bati", "nombre_pieces", "prix_m2", "nb_dependances",
                 "section", "voie", "longitude", "latitude")
clean.repartition("annee").write.mode("overwrite").partitionBy("annee").parquet(CLEAN)   # 1 fichier / annee
t = step("ecriture_clean_parquet", t)
spark.catalog.clearCache()

# ---------------------------------------------------------------- 4. DATASETS FINAUX
c = spark.read.parquet(CLEAN)
annuel = (c.groupBy("annee", "segment").agg(
            F.count("*").alias("nb_ventes"),
            F.expr("percentile(prix_m2, 0.5)").alias("prix_m2_median"),
            F.expr("percentile(prix_m2, 0.25)").alias("prix_m2_p25"),
            F.expr("percentile(prix_m2, 0.75)").alias("prix_m2_p75"),
            F.avg("prix_m2").alias("prix_m2_moyen"),
            F.expr("percentile(surface_reelle_bati, 0.5)").alias("surface_mediane"),
            F.expr("percentile(valeur_fonciere, 0.5)").alias("prix_median")))
w = Window.partitionBy("segment").orderBy("annee")
annuel = (annuel.withColumn("evol_median_pct",
                            F.round(100 * (F.col("prix_m2_median") / F.lag("prix_m2_median").over(w) - 1), 1))
                .select("annee", "segment", "nb_ventes",
                        *[F.round(x, 0).alias(x) for x in ["prix_m2_median", "prix_m2_p25", "prix_m2_p75",
                                                           "prix_m2_moyen", "prix_median"]],
                        F.round("surface_mediane", 1).alias("surface_mediane"), "evol_median_pct")
                .orderBy("segment", "annee"))
annuel.write.mode("overwrite").parquet(f"{FINAL}/prix_m2_annuel")
annuel.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{FINAL}/csv/prix_m2_annuel")

ws = Window.partitionBy("segment", "section").orderBy(F.desc("n_voie"), "voie")   # tri deterministe en cas d egalite
voies = (c.groupBy("segment", "section", "voie").agg(F.count("*").alias("n_voie"))
          .withColumn("r", F.row_number().over(ws)).filter("r = 1").select("segment", "section", F.col("voie").alias("voie_principale")))
sections = (c
             .groupBy("segment", "section").agg(
                F.count("*").alias("nb_ventes"),
                F.round(F.expr("percentile(prix_m2, 0.5)"), 0).alias("prix_m2_median"),
                F.round(F.avg("latitude"), 5).alias("lat"), F.round(F.avg("longitude"), 5).alias("lon"))
             .filter(F.col("nb_ventes") >= args.min_ventes_section)
             .join(voies, ["segment", "section"], "left")
             .withColumn("rang", F.row_number().over(Window.partitionBy("segment").orderBy(F.desc("prix_m2_median"))))
             .orderBy("segment", "rang"))
sections.write.mode("overwrite").parquet(f"{FINAL}/prix_m2_sections")
sections.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{FINAL}/csv/prix_m2_sections")
t = step("datasets_finaux", t)

# ---------------------------------------------------------------- 5. RAPPORT QUALITE + METRIQUES
report = {"run_id": RUN_ID, "master": spark.sparkContext.master, "app_id": spark.sparkContext.applicationId,
          "lignes_brutes": n_raw, "mutations_finales": n8, "params": vars(args), "qualite": quality,
          "timings_s": timings, "total_s": round(time.time() - t_start, 2)}
# ecrit par le driver via l'API Hadoop FileSystem (pas de job Spark => pas de memoire executeur)
jpath = spark._jvm.org.apache.hadoop.fs.Path(f"{OUT}/processed/quality/run={RUN_ID}/quality_report.json")
out = jpath.getFileSystem(spark._jsc.hadoopConfiguration()).create(jpath, True)
out.write(bytearray(json.dumps(report, ensure_ascii=False, indent=2, default=str).encode("utf-8"))); out.close()
print("\n=== prix_m2_annuel ===");  spark.read.parquet(f"{FINAL}/prix_m2_annuel").orderBy("segment", "annee").show(30, truncate=False)
print("=== top sections ===");      spark.read.parquet(f"{FINAL}/prix_m2_sections").filter("rang <= 5").orderBy("segment", "rang").show(20, truncate=False)
print(json.dumps({"app_id": report["app_id"], "total_s": report["total_s"], "timings_s": timings}))
spark.stop()
