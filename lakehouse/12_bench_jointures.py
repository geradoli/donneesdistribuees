"""MISSION 4 : benchmark de jointures (référence sort-merge vs shuffled hash vs broadcast) + équivalence des résultats."""
import argparse
from pyspark.sql import functions as F
from config import get_spark
from m4_common import CONF_REF, OUT, bench, conf, env_info, plan_text, rd, save_csv

ap = argparse.ArgumentParser()
ap.add_argument("--repeat", type=int, default=3)
a = ap.parse_args()
spark = get_spark("m4-jointures")
env_info(spark)


def requete(broadcast):
    f, dp, dc = rd(spark, "gold", "fact_interactions"), rd(spark, "gold", "dim_produit"), rd(spark, "gold", "dim_client")
    if broadcast:
        dp, dc = F.broadcast(dp), F.broadcast(dc)
    return (f.join(dp, "product_id").join(dc, "user_id").groupBy("categorie", "segment")
             .agg(F.count("*").alias("nb_events"), F.round(F.sum("prix"), 2).alias("somme_prix")))


VARIANTES = {
    "reference_sortmerge": (CONF_REF, False),
    "shuffled_hash": ({**CONF_REF, "spark.sql.join.preferSortMergeJoin": "false"}, False),
    "optimise_broadcast": ({**CONF_REF, "spark.sql.autoBroadcastJoinThreshold": "10m"}, True),
}
rows, resultats = [], {}
n = rd(spark, "gold", "fact_interactions").count()
for nom, (c, bc) in VARIANTES.items():
    with conf(spark, c):
        open(f"{OUT}/plans/jointure_{nom}.txt", "w").write(plan_text(requete(bc)))
        rows.append(bench(spark, nom, lambda: requete(bc), a.repeat, {"lignes_fait": n}))
        resultats[nom] = sorted(tuple(r) for r in requete(bc).collect())
    print(rows[-1])

ref = resultats["reference_sortmerge"]
for nom, r in resultats.items():
    print(f"Équivalence {nom} vs référence : {'OK' if r == ref else 'DIFFÉRENT'} ({len(r)} groupes)")
base = next(r for r in rows if r["test"] == "reference_sortmerge")["duration_s"]
for r in rows:
    r["gain_vs_reference"] = round(base / r["duration_s"], 2) if r["duration_s"] else None
save_csv("bench_jointures", rows)
