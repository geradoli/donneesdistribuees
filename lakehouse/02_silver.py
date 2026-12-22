"""SILVER : typage, nettoyage, déduplication, enrichissement, isolement des rejets."""
import argparse
from pyspark.sql import functions as F, Window
from config import (EVENT_TYPES, ORDER_STATUS, PAYMENT_STATUS, already_present,
                    get_spark, log_quality, p, upsert)

ap = argparse.ArgumentParser()
ap.add_argument("--batch-id", required=True)
a = ap.parse_args()
spark = get_spark("silver")
rd = lambda layer, t: spark.read.format("delta").load(p(layer, t))
bronze = lambda t: rd("bronze", t).filter(F.col("_batch_id") == a.batch_id)
META = ["_batch_id", "_ingest_ts", "_source_file"]
TS = lambda c: F.try_to_timestamp(clean(c))   # ← global tolerant timestamp cast


def clean(c):  # trim + chaîne vide -> NULL
    return F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c)))


def typed(b, raw_cols, **casts):
    """Colonnes nettoyées (casts via kwargs) + ligne brute conservée en JSON pour les rejets."""
    cols = [casts.get(c, clean(c)).alias(c) for c in raw_cols]
    return b.select(F.to_json(F.struct(*raw_cols)).alias("_raw_json"), *cols, *META)


def write_rejects(rej, table):
    (rej.select(F.lit(table).alias("source_table"), "reject_reason",
                F.col("_raw_json").alias("record_json"), *META)
        .write.format("delta").mode("append").partitionBy("source_table").save(p("silver", "_rejected")))


def finish(table, n_in, e, key, cols, partition_by=None, latest_wins=False):
    """Valides/rejetés, déduplication, MERGE idempotent, journal qualité."""
    e = e.cache()
    rej = e.filter(F.col("reject_reason").isNotNull())
    ok = e.filter(F.col("reject_reason").isNull())
    order = F.col("_ingest_ts").desc() if latest_wins else F.col("_ingest_ts").asc()
    w = Window.partitionBy(key).orderBy(order, F.col("_source_file"))
    valid = ok.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").select(*cols).cache()
    n_rej, n_ok, n_valid = rej.count(), ok.count(), valid.count()
    n_dup = n_ok - n_valid
    path = p("silver", table)
    if not latest_wins:
        n_dup += already_present(spark, valid, path, key)      # doublons vs lots précédents
    write_rejects(rej, table)
    upsert(spark, valid, path, key, partition_by, latest_wins)
    log_quality(spark, a.batch_id, table, n_in, n_dup, n_rej, n_valid)
    print(f"[silver] {table}: in={n_in} valid={n_valid} rejected={n_rej} duplicates={n_dup}")
    e.unpersist(); valid.unpersist()


# ---------- clients
b = bronze("clients")
if b.take(1):
    t = typed(b, ["user_id", "date_inscription", "ville", "segment"],
              date_inscription=F.to_date(clean("date_inscription")))
    reason = (F.when(F.col("user_id").isNull(), "null_user_id")
               .when(F.col("date_inscription").isNull(), "invalid_signup_date"))
    finish("clients", b.count(), t.withColumn("reject_reason", reason), "user_id",
           ["user_id", "date_inscription", "ville", "segment", *META], latest_wins=True)

# ---------- produits
b = bronze("produits")
if b.take(1):
    t = typed(b, ["product_id", "categorie", "prix"], prix=clean("prix").cast("double"))
    reason = (F.when(F.col("product_id").isNull(), "null_product_id")
               .when(F.col("prix").isNull() | (F.col("prix") <= 0), "invalid_price")
               .when(F.col("categorie").isNull(), "null_category"))
    finish("produits", b.count(), t.withColumn("reject_reason", reason), "product_id",
           ["product_id", "categorie", "prix", *META], latest_wins=True)

# ---------- lignes de commande (pas de clé unique : table rechargée en entier, écriture overwrite idempotente)
b = bronze("lignes_commande")
if b.take(1):
    t = typed(b, ["order_id", "product_id", "quantite", "prix_unitaire"],
              quantite=clean("quantite").cast("int"), prix_unitaire=clean("prix_unitaire").cast("double"))
    prods = rd("silver", "produits").select("product_id", "categorie", F.lit(True).alias("_p_ok"))
    t = t.join(F.broadcast(prods), "product_id", "left")
    reason = (F.when(F.col("order_id").isNull(), "null_order_id")
               .when(F.col("product_id").isNull(), "null_product_id")
               .when(F.col("quantite").isNull() | (F.col("quantite") <= 0), "invalid_quantity")
               .when(F.col("prix_unitaire").isNull() | (F.col("prix_unitaire") <= 0), "invalid_price")
               .when(F.col("_p_ok").isNull(), "unknown_product"))
    e = t.withColumn("reject_reason", reason).cache()
    ok = e.filter("reject_reason is null").select("order_id", "product_id", "quantite", "prix_unitaire",
                                                  "categorie", *META)
    n_in, n_rej, n_ok = b.count(), e.filter("reject_reason is not null").count(), ok.count()
    write_rejects(e.filter("reject_reason is not null"), "lignes_commande")
    ok.write.format("delta").mode("overwrite").save(p("silver", "lignes_commande"))
    log_quality(spark, a.batch_id, "lignes_commande", n_in, 0, n_rej, n_ok)
    print(f"[silver] lignes_commande: in={n_in} valid={n_ok} rejected={n_rej}")
    e.unpersist()

# ---------- commandes
b = bronze("commandes")
if b.take(1):
    t = typed(b, ["order_id", "user_id", "montant", "statut", "date_commande", "nb_articles"],
              montant=clean("montant").cast("double"), statut=F.lower(clean("statut")),
              date_commande=TS("date_commande"), nb_articles=clean("nb_articles").cast("int"))
    cl = rd("silver", "clients").select("user_id", F.lit(True).alias("_u_ok"), "segment")
    t = t.join(F.broadcast(cl), "user_id", "left")
    reason = (F.when(F.col("order_id").isNull(), "null_order_id")
               .when(F.col("user_id").isNull(), "null_user_id")
               .when(F.col("montant").isNull() | (F.col("montant") <= 0), "invalid_amount")
               .when(F.col("statut").isNull() | ~F.col("statut").isin(*ORDER_STATUS), "invalid_status")
               .when(F.col("date_commande").isNull(), "invalid_timestamp")
               .when(F.col("_u_ok").isNull(), "unknown_user"))
    t = (t.withColumn("reject_reason", reason).withColumn("order_date", F.to_date("date_commande"))
          .withColumn("order_month", F.date_format("date_commande", "yyyy-MM")))
    finish("commandes", b.count(), t, "order_id",
           ["order_id", "user_id", "montant", "statut", "date_commande", "order_date", "order_month",
            "nb_articles", "segment", *META], latest_wins=True)

# ---------- paiements (un paiement réémis = même payment_id -> une seule ligne)
b = bronze("paiements")
if b.take(1):
    t = typed(b, ["payment_id", "order_id", "montant", "statut", "moyen", "date_paiement"],
              montant=clean("montant").cast("double"), statut=F.lower(clean("statut")),
              date_paiement=TS("date_paiement"))
    cmd = rd("silver", "commandes").select("order_id", "user_id", F.lit(True).alias("_o_ok"))
    t = t.join(F.broadcast(cmd), "order_id", "left")
    reason = (F.when(F.col("payment_id").isNull(), "null_payment_id")
               .when(F.col("order_id").isNull(), "null_order_id")
               .when(F.col("montant").isNull() | (F.col("montant") <= 0), "invalid_amount")
               .when(F.col("statut").isNull() | ~F.col("statut").isin(*PAYMENT_STATUS), "invalid_status")
               .when(F.col("date_paiement").isNull(), "invalid_timestamp")
               .when(F.col("_o_ok").isNull(), "orphan_order"))
    t = t.withColumn("reject_reason", reason).withColumn("payment_date", F.to_date("date_paiement"))
    finish("paiements", b.count(), t, "payment_id",
           ["payment_id", "order_id", "user_id", "montant", "statut", "moyen", "date_paiement",
            "payment_date", *META], latest_wins=True)

# ---------- interactions
b = bronze("interactions")
if b.take(1):
    raw = ["event_id", "user_id", "product_id", "session_id", "event_type", "event_ts", "ingestion_ts", "order_id"]
    t = typed(b, raw, event_type=F.lower(clean("event_type")),
              event_ts=TS("event_ts"), ingestion_ts=TS("ingestion_ts"))
    cl = rd("silver", "clients").select("user_id", F.lit(True).alias("_u_ok"), "ville", "segment", "date_inscription")
    pr = rd("silver", "produits").select("product_id", "categorie", F.col("prix").alias("prix_produit"))
    t = t.join(F.broadcast(cl), "user_id", "left").join(F.broadcast(pr), "product_id", "left")
    reason = (F.when(F.col("event_id").isNull(), "null_event_id")
               .when(F.col("user_id").isNull(), "null_user_id")
               .when(F.col("product_id").isNull(), "null_product_id")
               .when(F.col("event_type").isNull() | ~F.col("event_type").isin(*EVENT_TYPES), "invalid_event_type")
               .when(F.col("event_ts").isNull(), "invalid_timestamp")
               .when(F.col("event_ts") > F.current_timestamp(), "future_timestamp")
               .when(F.col("_u_ok").isNull(), "unknown_user")
               .when(F.col("categorie").isNull(), "unknown_product"))
    t = (t.withColumn("reject_reason", reason)
          .withColumn("event_date", F.to_date("event_ts"))
          .withColumn("event_month", F.date_format("event_ts", "yyyy-MM"))
          .withColumn("ingestion_delay_s", F.col("ingestion_ts").cast("long") - F.col("event_ts").cast("long"))
          .withColumn("is_late", F.col("ingestion_delay_s") >= 120))   # seuil du kit : retard de 2 à 30 min
    # Partition = mois (le jour donnerait trop de petits fichiers)
    finish("interactions", b.count(), t, "event_id",
           ["event_id", "user_id", "product_id", "session_id", "event_type", "event_ts", "ingestion_ts",
            "order_id", "event_date", "event_month", "ingestion_delay_s", "is_late",
            "categorie", "prix_produit", "ville", "segment", "date_inscription", *META],
           partition_by=["event_month"])