"""MISSION 4 : scalabilité batch -- le pipeline d'indicateurs sur plusieurs volumes de données."""
import argparse
from pyspark.sql import functions as F
from config import get_spark
from m4_common import bench, env_info, rd, save_csv

ap = argparse.ArgumentParser()
ap.add_argument("--dates", nargs="+", default=["2026-10-16", "2026-11-01", "2026-12-01"],
                help="bornes (exclues) : plus la date est tardive, plus le volume traité est grand")
ap.add_argument("--repeat", type=int, default=3)
ap.add_argument("--label", default="", help="étiquette libre (ex. echelle0.05)")
a = ap.parse_args()
spark = get_spark("m4-scalabilite")
env_info(spark)
from m4_common import indicators

rows = []
for d in a.dates:
    n = (rd(spark, "silver", "interactions").filter(F.col("event_date") < d).count()
         + rd(spark, "silver", "commandes").filter(F.col("order_date") < d).count()
         + rd(spark, "silver", "paiements").filter(F.col("payment_date") < d).count())
    r = bench(spark, f"indicateurs_<{d}", lambda: list(indicators(spark, d).values()), a.repeat,
              {"date_to": d, "lignes_entree": n, "etiquette": a.label})
    r["debit_lignes_s"] = round(n / r["duration_s"]) if r["duration_s"] else None
    rows.append(r); print(r)
save_csv(f"bench_scalabilite{('_' + a.label) if a.label else ''}", rows)
