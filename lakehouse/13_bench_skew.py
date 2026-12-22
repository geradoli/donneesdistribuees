"""MISSION 4 : data skew (40 % des interactions sur P00042) -> mesure puis corrections (AQE, salage, broadcast)."""
import argparse
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from config import get_spark, p
from m4_common import CONF_REF, bench, conf, env_info, rd, save_csv

HOT, FRAC, N_SALT = "P00042", 0.4, 8
ap = argparse.ArgumentParser()
ap.add_argument("--repeat", type=int, default=3)
a = ap.parse_args()
spark = get_spark("m4-skew")
env_info(spark)

# ---- Jeu déséquilibré, figé sur disque pour que toutes les mesures portent sur les mêmes données (graine 42)
ev = rd(spark, "gold", "fact_interactions").select("event_id", "product_id", "user_id", "event_type")
chemin = p("gold", "_bench_fact_interactions_skew")
if not DeltaTable.isDeltaTable(spark, chemin):
    (ev.withColumn("product_id", F.when(F.rand(42) < FRAC, F.lit(HOT)).otherwise(F.col("product_id")))
       .write.format("delta").mode("overwrite").save(chemin))
ev_skew = spark.read.format("delta").load(chemin)
dim = rd(spark, "gold", "dim_produit").select("product_id", "categorie")
for nom, d in [("équilibré", ev), ("déséquilibré", ev_skew)]:
    top = d.groupBy("product_id").count().orderBy(F.desc("count")).first()
    print(f"Part du produit le plus fréquent ({nom}) : {top['product_id']} = {top['count'] / d.count():.1%}")


def jointure(e, broadcast=False):
    return (e.join(F.broadcast(dim) if broadcast else dim, "product_id")
             .groupBy("product_id", "categorie").agg(F.count("*").alias("nb")))


def salage(e):
    """Salage de la clé chaude : le gros côté est réparti sur N_SALT sous-clés, la dimension est répliquée N_SALT fois."""
    big = e.withColumn("salt", F.when(F.col("product_id") == HOT, (F.rand(7) * N_SALT).cast("int")).otherwise(F.lit(0)))
    d = dim.withColumn("salt", F.explode(F.when(F.col("product_id") == HOT, F.sequence(F.lit(0), F.lit(N_SALT - 1)))
                                          .otherwise(F.array(F.lit(0)))))
    return big.join(d, ["product_id", "salt"]).groupBy("product_id", "categorie").agg(F.count("*").alias("nb"))


AQE = {"spark.sql.adaptive.enabled": "true", "spark.sql.adaptive.skewJoin.enabled": "true",
       "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "2",
       "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "64k",     # abaissé car volumes réduits
       "spark.sql.adaptive.advisoryPartitionSizeInBytes": "64k",
       "spark.sql.adaptive.coalescePartitions.enabled": "false",
       "spark.sql.autoBroadcastJoinThreshold": "-1"}

STRATS = [
    ("1_equilibre_reference", CONF_REF, lambda: jointure(ev)),
    ("2_skew_reference", CONF_REF, lambda: jointure(ev_skew)),
    ("3_skew_aqe_skewjoin", AQE, lambda: jointure(ev_skew)),
    ("4_skew_salage", CONF_REF, lambda: salage(ev_skew)),
    ("5_skew_broadcast", CONF_REF, lambda: jointure(ev_skew, broadcast=True)),
]
rows, res = [], {}
for nom, c, make in STRATS:
    with conf(spark, c):
        rows.append(bench(spark, nom, make, a.repeat))
        res[nom] = sorted(tuple(r) for r in make().collect())
    print(rows[-1])
ref = res["2_skew_reference"]
for nom in ["3_skew_aqe_skewjoin", "4_skew_salage", "5_skew_broadcast"]:
    print(f"Équivalence {nom} vs 2_skew_reference : {'OK' if res[nom] == ref else 'DIFFÉRENT'}")
save_csv("bench_skew", rows)
print("Lire : rec_ratio / task_ratio = max / médiane des tâches du stage de jointure (1 = parfaitement équilibré).")
