"""GOLD : modèle dimensionnel (étoile) + agrégats métier. Écriture en overwrite => nouvelle version Delta."""
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from config import get_spark, p

spark = get_spark("gold")
rd = lambda t: spark.read.format("delta").load(p("silver", t))


def save(df, name, partition_by=None):
    w = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        w = w.partitionBy(*partition_by)
    w.save(p("gold", name))
    DeltaTable.forPath(spark, p("gold", name)).optimize().executeCompaction()   # compaction des petits fichiers
    print(f"[gold] {name}: {spark.read.format('delta').load(p('gold', name)).count()} lignes")


clients, prods, ev, orders, pay, lines = (rd(t) for t in
    ["clients", "produits", "interactions", "commandes", "paiements", "lignes_commande"])
dk = lambda c: F.date_format(c, "yyyyMMdd").cast("int")

# ---- Dimensions
save(clients.select("user_id", "date_inscription", "ville", "segment"), "dim_client")
save(prods.select("product_id", "categorie", "prix"), "dim_produit")
r1 = ev.select(F.min("event_date").alias("a"), F.max("event_date").alias("b")).first()
r2 = orders.select(F.min("order_date").alias("a"), F.max("order_date").alias("b")).first()
d_min, d_max = min(r1["a"], r2["a"]), max(r1["b"], r2["b"])
save(spark.range(1).select(F.explode(F.sequence(F.to_date(F.lit(str(d_min))), F.to_date(F.lit(str(d_max))))).alias("date"))
     .select(dk("date").alias("date_key"), "date", F.year("date").alias("annee"), F.month("date").alias("mois"),
             F.dayofweek("date").alias("jour_semaine"), F.dayofweek("date").isin(1, 7).alias("is_weekend")),
     "dim_date")

# ---- Faits
paid = pay.groupBy("order_id").agg(
    F.sum(F.when(F.col("statut") == "valide", F.col("montant")).otherwise(0.0)).alias("paid_amount"))
fact_cmd = (orders.join(paid, "order_id", "left").fillna({"paid_amount": 0.0})
            .select("order_id", "user_id", dk("order_date").alias("date_key"), "date_commande", "order_month",
                    "montant", "statut", "nb_articles", "paid_amount",
                    ((F.col("statut") == "payee") & (F.col("paid_amount") > 0)).alias("is_paid")))
save(fact_cmd, "fact_commandes", ["order_month"])

fact_lignes = (lines.join(fact_cmd.select("order_id", "user_id", "date_key", "order_month", "is_paid"), "order_id")
               .select("order_id", "user_id", "product_id", "categorie", "date_key", "order_month", "quantite",
                       "prix_unitaire", (F.col("quantite") * F.col("prix_unitaire")).alias("montant_ligne"), "is_paid"))
save(fact_lignes, "fact_lignes_commande", ["order_month"])

fact_inter = ev.select("event_id", "user_id", "product_id", "session_id", "event_type", "order_id",
                       dk("event_date").alias("date_key"), "event_ts", "ingestion_ts", "ingestion_delay_s",
                       "is_late", "event_month")
save(fact_inter, "fact_interactions", ["event_month"])

# ---- Agrégats métier
save(fact_cmd.groupBy("date_key").agg(
        F.count("*").alias("nb_commandes"),
        F.sum(F.col("is_paid").cast("int")).alias("nb_commandes_payees"),
        F.round(F.sum(F.when(F.col("is_paid"), F.col("paid_amount")).otherwise(0.0)), 2).alias("ca_paye")),
     "agg_ventes_jour")

W = {"view": 1, "add_to_cart": 3, "remove_from_cart": 0, "purchase": 5}   # pondération du score de popularité
score = sum(F.when(F.col("event_type") == k, v).otherwise(0) for k, v in W.items())
save(fact_inter.join(prods.select("product_id", "categorie"), "product_id")
     .groupBy("product_id", "categorie").agg(
         *[F.sum((F.col("event_type") == k).cast("int")).alias(f"nb_{k}") for k in W],
         F.sum(score).alias("score_popularite")), "agg_popularite_produit")

save(fact_lignes.filter("is_paid").groupBy("categorie").agg(
        F.count("*").alias("nb_lignes"), F.sum("quantite").alias("quantite_vendue"),
        F.round(F.sum("montant_ligne"), 2).alias("ca_lignes")), "agg_ca_categorie")

save(fact_inter.groupBy("user_id", "date_key").agg(
        F.count("*").alias("nb_events"), F.countDistinct("session_id").alias("nb_sessions"),
        *[F.sum((F.col("event_type") == k).cast("int")).alias(f"nb_{k}") for k in ["view", "add_to_cart", "purchase"]]),
     "agg_activite_client_jour")
