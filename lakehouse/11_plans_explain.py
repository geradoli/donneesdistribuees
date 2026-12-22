"""MISSION 4 : analyse des plans d'exécution (explain), shuffles et jointures. Option --pause pour la Spark UI."""
import argparse
from config import get_spark
from m4_common import CONF_REF, OUT, conf, indicators, plan_summary, plan_text, rd

ap = argparse.ArgumentParser()
ap.add_argument("--pause", action="store_true", help="garde la Spark UI ouverte (http://localhost:4040)")
a = ap.parse_args()
spark = get_spark("m4-plans")


def requete(broadcast):
    f, dp, dc = rd(spark, "gold", "fact_interactions"), rd(spark, "gold", "dim_produit"), rd(spark, "gold", "dim_client")
    if broadcast:
        from pyspark.sql.functions import broadcast as b
        dp, dc = b(dp), b(dc)
    return (f.join(dp, "product_id").join(dc, "user_id")                    # transformations (paresseuses)
             .groupBy("categorie", "segment").count())


cas = {
    "reference_sortmerge": (CONF_REF, requete(False)),
    "optimise_broadcast": ({**CONF_REF, "spark.sql.autoBroadcastJoinThreshold": "10m"}, requete(True)),
    "indicateur_popularite": (CONF_REF, indicators(spark)["popularite"]),
}
for nom, (c, df) in cas.items():
    with conf(spark, c):
        txt = plan_text(df)                                                  # explain("formatted")
    open(f"{OUT}/plans/{nom}.txt", "w").write(txt)
    print(f"\n{'=' * 10} {nom} {'=' * 10}\n{txt}\nRésumé : {plan_summary(txt)}")

print("""
GRILLE DE LECTURE (à recopier dans le rapport)
- Transformations (paresseuses) : join, groupBy, agg, filter, withColumn -> construisent le plan, rien ne s'exécute.
- Actions : write / count / show / collect -> déclenchent un job Spark.
- Narrow : Filter, Project, Scan, HashAggregate partiel (pas de déplacement de données).
- Wide  : 'Exchange' = shuffle (hashpartitioning, rangepartitioning, SinglePartition pour rank()) -> nouveau stage.
- Jointures : SortMergeJoin = 2 Exchange + 2 Sort ; BroadcastHashJoin = BroadcastExchange de la petite table, pas de shuffle du gros côté.
Spark UI : onglet SQL / DataFrame (graphe du plan), onglet Stages (shuffle read/write, durée des tâches), onglet Jobs.""")
if a.pause:
    input("\nSpark UI sur http://localhost:4040 — faites vos captures puis appuyez sur Entrée...")
