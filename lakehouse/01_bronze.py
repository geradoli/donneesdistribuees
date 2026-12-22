"""BRONZE : données brutes du kit (tout en string), append-only, avec métadonnées d'ingestion.

Le kit produit un seul jeu (1er oct. -> 30 nov. 2026). Pour obtenir plusieurs versions Delta, on le charge
en deux lots incrémentaux par date : --date-to 2026-11-01 (lot 1), puis --date-from 2026-11-01 (lot 2).
"""
import argparse, os
from pyspark.sql import functions as F  # pyright: ignore[reportMissingImports]
from config import RAW, get_spark, p

TABLES = ["clients", "produits", "lignes_commande", "commandes", "paiements", "interactions"]
REFERENCE = {"clients", "produits", "lignes_commande"}          # référentiels : chargés une seule fois
DATE_COL = {"interactions": "event_ts", "commandes": "date_commande", "paiements": "date_paiement"}
PARTITIONED = {"interactions": ["_ingest_date"]}                # Bronze : partition par date d'ingestion

ap = argparse.ArgumentParser()
ap.add_argument("--batch-id", required=True)
ap.add_argument("--input-dir", default=RAW)
ap.add_argument("--date-from", default=None, help="inclus, ex. 2026-11-01")
ap.add_argument("--date-to", default=None, help="exclu, ex. 2026-11-01")
ap.add_argument("--no-reference", action="store_true", help="ne pas recharger clients/produits/lignes")
a = ap.parse_args()


def locate(src, name):
    """Fichier unique (.csv/.parquet) ou dossier part-*.csv|parquet produit par le kit."""
    for ext in ("csv", "parquet"):
        f = f"{src}/{name}.{ext}"
        if os.path.isfile(f):
            return f, ext
    d = f"{src}/{name}"
    if os.path.isdir(d):
        return d, ("parquet" if any(x.endswith(".parquet") for x in os.listdir(d)) else "csv")
    return None, None


spark = get_spark("bronze")
for t in TABLES:
    if a.no_reference and t in REFERENCE:
        continue
    path, fmt = locate(a.input_dir, t)
    if path is None:
        print(f"[bronze] {t}: introuvable dans {a.input_dir}, ignoré"); continue
    if fmt == "csv":
        df = spark.read.option("header", True).option("inferSchema", False).csv(path)
    else:
        df = spark.read.parquet(path)
        df = df.select(*[F.col(c).cast("string").alias(c) for c in df.columns])   # même contrat : tout en string
    if t in DATE_COL:                                            # lots incrémentaux par date métier
        c = F.col(DATE_COL[t])
        if a.date_from:
            df = df.filter((c >= a.date_from) | c.isNull())
        if a.date_to:
            df = df.filter(c < a.date_to)
    df = (df.withColumn("_batch_id", F.lit(a.batch_id))
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_ingest_date", F.to_date(F.current_timestamp()))
            .withColumn("_source_file", F.input_file_name())
            .withColumn("_source_system", F.lit("generer_donnees_projet")))
    w = df.write.format("delta").mode("append")
    if t in PARTITIONED:
        w = w.partitionBy(*PARTITIONED[t])
    w.save(p("bronze", t))
    print(f"[bronze] {t}: {spark.read.format('delta').load(p('bronze', t)).filter(F.col('_batch_id') == a.batch_id).count()} lignes (lot {a.batch_id})")
