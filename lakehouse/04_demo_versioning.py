"""Démonstration : schémas, échantillons, qualité, historique, time travel, RESTORE."""
import json, os
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from config import RAW, get_spark, p

spark = get_spark("demo")
rd = lambda l, t, **o: spark.read.format("delta").options(**o).load(p(l, t))


def title(s): print(f"\n{'=' * 8} {s} {'=' * 8}")


title("1. Schémas et échantillons")
for layer, t in [("bronze", "interactions"), ("silver", "interactions"), ("silver", "_rejected"),
                 ("gold", "fact_commandes"), ("gold", "agg_popularite_produit")]:
    print(f"\n-- {layer}.{t}"); rd(layer, t).printSchema(); rd(layer, t).show(5, truncate=40)

title("2. Qualité : journal par lot et motifs de rejet")
qr = rd("silver", "_quality_report")
qr.orderBy("batch_id", "table_name").show(truncate=False)
rd("silver", "_rejected").groupBy("source_table", "reject_reason").count().orderBy("source_table", "count").show(40)
tot = qr.groupBy("table_name").agg(F.sum("bronze_rows").alias("bronze"), F.sum("duplicates").alias("doublons_elimines"),
                                   F.sum("rejected").alias("rejetes"), F.sum("valid_rows").alias("valides"))
tot.show()
res = f"{RAW}/_resume.json"
if os.path.exists(res):
    inj = json.load(open(res))["injectes"]
    print("Anomalies injectées par le générateur (_resume.json) :", json.dumps(inj, ensure_ascii=False))
    print("Lecture : doublons injectés ≈ doublons éliminés (un doublon d'une ligne invalide est compté dans les rejets) ; "
          "invalides injectés ≈ rejetés (rejets supplémentaires : références orphelines en cascade).")
si = rd("silver", "interactions")
print("Unicité silver.interactions :", si.count(), "lignes /", si.select("event_id").distinct().count(), "event_id distincts")
print("Événements tardifs (retard >= 2 min) :", si.filter("is_late").count())
print("Commandes 'payee' sans paiement valide en Silver (paiement rejeté) :",
      rd("gold", "fact_commandes").filter("statut = 'payee' and not is_paid").count())

title("3. Historique des versions (silver.commandes, gold.agg_ventes_jour)")
for layer, t in [("silver", "commandes"), ("gold", "agg_ventes_jour")]:
    print(f"-- {layer}.{t}")
    (DeltaTable.forPath(spark, p(layer, t)).history()
     .select("version", "timestamp", "operation", F.col("operationMetrics")["numOutputRows"].alias("rows_out"))
     .orderBy("version").show(truncate=False))

title("4. Time travel")
h = DeltaTable.forPath(spark, p("silver", "commandes")).history().orderBy("version")
v0_ts = str(h.first()["timestamp"])
old, cur = rd("silver", "commandes", versionAsOf=0), rd("silver", "commandes")
print(f"silver.commandes : version 0 = {old.count()} lignes, version courante = {cur.count()} lignes")
print("Commandes ajoutées depuis la version 0 :", cur.select("order_id").exceptAll(old.select("order_id")).count())
print("Même lecture par timestamp :", rd("silver", "commandes", timestampAsOf=v0_ts).count())
g_old, g_cur = rd("gold", "agg_ventes_jour", versionAsOf=0), rd("gold", "agg_ventes_jour")
ca = lambda d: d.agg(F.round(F.sum("ca_paye"), 2)).first()[0]
print(f"CA payé gold.agg_ventes_jour : version 0 (octobre) = {ca(g_old)} | version courante (oct.+nov.) = {ca(g_cur)}")

title("5. Incident simulé puis RESTORE")
dt = DeltaTable.forPath(spark, p("silver", "paiements"))
v_before = dt.history(1).select("version").first()[0]
n0 = rd("silver", "paiements").count()
dt.delete("statut = 'valide'")                                   # erreur de manipulation
n1 = rd("silver", "paiements").count()
dt.restoreToVersion(v_before)                                    # retour arrière
n2 = rd("silver", "paiements").count()
print(f"avant={n0} | après suppression accidentelle={n1} | après RESTORE vers v{v_before}={n2}")
assert n0 == n2, "Le RESTORE n'a pas rétabli l'état initial"
dt.history().select("version", "operation").orderBy("version").show()
