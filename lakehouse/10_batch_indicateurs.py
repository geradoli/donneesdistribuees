"""MISSION 4 : pipeline batch Spark -> tables analytiques (CA des commandes payées, nb de commandes, popularité)."""
from pyspark.sql import functions as F
from config import get_spark, p
from m4_common import indicators, rd

spark = get_spark("m4-indicateurs")
res = indicators(spark)

# ---- Écriture des tables analytiques (Delta) : une action par table
for name, df in res.items():
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(p("gold", f"batch_{name}"))
    print(f"[batch] gold/batch_{name}: {spark.read.format('delta').load(p('gold', f'batch_{name}')).count()} lignes")

print("\n-- CA des commandes payées (10 derniers jours)")
res["ca_jour"].orderBy(F.desc("order_date")).show(10)
print("-- Top 10 produits par score de popularité")
res["popularite"].orderBy("rang").show(10)

# ---- Même indicateur en Spark SQL (nombre de commandes par statut) + vérification d'égalité
rd(spark, "silver", "commandes").createOrReplaceTempView("commandes")
sql = spark.sql("SELECT statut, COUNT(*) AS nb_commandes FROM commandes GROUP BY statut ORDER BY nb_commandes DESC")
sql.show()
n_sql = sql.agg(F.sum("nb_commandes")).first()[0]
n_df = res["commandes_statut"].agg(F.sum("nb_commandes")).first()[0]
print(f"Contrôle SQL vs DataFrame : {n_sql} = {n_df} -> {'OK' if n_sql == n_df else 'ERREUR'}")

# ---- Contrôle 1 : un paiement réémis ne doit pas être compté deux fois
bp = (rd(spark, "bronze", "paiements")
      .select("payment_id", F.col("montant").cast("double").alias("montant"), F.lower(F.trim("statut")).alias("statut"))
      .filter("statut = 'valide' and montant is not null"))
naif = bp.agg(F.round(F.sum("montant"), 2)).first()[0]
dedup = bp.dropDuplicates(["payment_id"]).agg(F.round(F.sum("montant"), 2)).first()[0]
print(f"\nContrôle doublons (Bronze, paiements valides) : somme naïve = {naif} | dédupliquée = {dedup} "
      f"| surcomptage évité = {round(naif - dedup, 2)}")

# ---- Contrôle 2 : cohérence avec le Gold de la mission 3
ca_batch = res["ca_jour"].agg(F.round(F.sum("ca_paye"), 2)).first()[0]
ca_gold = rd(spark, "gold", "agg_ventes_jour").agg(F.round(F.sum("ca_paye"), 2)).first()[0]
print(f"Contrôle cohérence : CA batch = {ca_batch} | CA gold (mission 3) = {ca_gold} -> {'OK' if ca_batch == ca_gold else 'ECART'}")
