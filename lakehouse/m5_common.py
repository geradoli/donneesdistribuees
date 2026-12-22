"""Utilitaires Mission 5 : session Spark + Kafka, schémas des topics, règles de validation, écritures Delta idempotentes."""
import os
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F, types as T
from config import EVENT_TYPES, ORDER_STATUS, PAYMENT_STATUS, p

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
CKPT_ROOT = os.path.abspath(os.environ.get("CHECKPOINT_ROOT", "./checkpoints"))
OUT = os.environ.get("RESULTS_PATH", "./resultats")
KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"      # aligné sur pyspark 3.5.1
TS_FMT = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"                              # horodatages JSON en UTC
os.makedirs(OUT, exist_ok=True)

STR, DBL, LNG, INT = T.StringType(), T.DoubleType(), T.LongType(), T.IntegerType()
S = lambda *f: T.StructType([T.StructField(n, t, True) for n, t in f])

# key = clé de partitionnement Kafka ; id = clé métier de déduplication ; ts = champ de temps événement
TOPIC_SPEC = {
    "clicks": dict(partitions=3, key="product_id", id="event_id", ts="event_ts", table="clicks_clean",
                   cols=["user_id", "product_id", "session_id", "event_type"],
                   schema=S(("event_id", STR), ("user_id", STR), ("product_id", STR), ("session_id", STR),
                            ("event_type", STR), ("event_ts", STR), ("publish_ts_ms", LNG))),
    "orders": dict(partitions=3, key="order_id", id="order_id", ts="date_commande", table="orders_clean",
                   cols=["user_id", "montant", "statut", "nb_articles"],
                   schema=S(("order_id", STR), ("user_id", STR), ("montant", DBL), ("statut", STR),
                            ("date_commande", STR), ("nb_articles", INT), ("publish_ts_ms", LNG))),
    "payments": dict(partitions=3, key="order_id", id="payment_id", ts="date_paiement", table="payments_clean",
                     cols=["order_id", "montant", "statut", "moyen"],
                     schema=S(("payment_id", STR), ("order_id", STR), ("montant", DBL), ("statut", STR),
                              ("moyen", STR), ("date_paiement", STR), ("publish_ts_ms", LNG))),
}


def get_spark_stream(app_name):
    builder = (SparkSession.builder.appName(app_name)
               .master(os.environ.get("SPARK_MASTER", "local[*]"))
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               # petit nombre de partitions de shuffle : l'état du streaming est lié à ce nombre (ne pas le changer
               # après un premier checkpoint)
               .config("spark.sql.shuffle.partitions", os.environ.get("STREAM_SHUFFLE_PARTITIONS", "8"))
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.legacy.timeParserPolicy", "CORRECTED"))
    return configure_spark_with_delta_pip(builder, extra_packages=[KAFKA_PKG]).getOrCreate()


def kafka_stream(spark, topic, starting="earliest", max_offsets=None):
    r = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP)
         .option("subscribe", topic).option("startingOffsets", starting).option("failOnDataLoss", "false"))
    if max_offsets:
        r = r.option("maxOffsetsPerTrigger", max_offsets)          # contre-pression : limite par micro-batch
    return r.load()


def _reason(topic):
    c = F.col
    bad_id = lambda *cols: F.greatest(*[c(x).isNull().cast("int") for x in cols]) == 1
    if topic == "clicks":
        return (F.when(c("j").isNull(), "json_invalide")
                 .when(bad_id("event_id", "user_id", "product_id"), "champ_obligatoire_manquant")
                 .when(c("event_type").isNull() | ~c("event_type").isin(*EVENT_TYPES), "type_invalide")
                 .when(c("event_time").isNull(), "horodatage_invalide"))
    if topic == "orders":
        return (F.when(c("j").isNull(), "json_invalide")
                 .when(bad_id("order_id", "user_id"), "champ_obligatoire_manquant")
                 .when(c("montant").isNull() | (c("montant") <= 0), "montant_invalide")
                 .when(c("statut").isNull() | ~c("statut").isin(*ORDER_STATUS), "statut_invalide")
                 .when(c("event_time").isNull(), "horodatage_invalide"))
    return (F.when(c("j").isNull(), "json_invalide")
             .when(bad_id("payment_id", "order_id"), "champ_obligatoire_manquant")
             .when(c("montant").isNull() | (c("montant") <= 0), "montant_invalide")
             .when(c("statut").isNull() | ~c("statut").isin(*PAYMENT_STATUS), "statut_invalide")
             .when(c("event_time").isNull(), "horodatage_invalide"))


def parse(kafka_df, topic):
    """Désérialise le JSON, calcule le temps événement et le motif de rejet (NULL = valide)."""
    spec = TOPIC_SPEC[topic]
    return (kafka_df.select("partition", "offset", F.col("timestamp").alias("kafka_ts"),
                            F.col("value").cast("string").alias("raw_value"))
            .withColumn("j", F.from_json("raw_value", spec["schema"]))
            .select("*", "j.*")
            .withColumn("event_time", F.to_timestamp(F.col(spec["ts"]), TS_FMT))
            .withColumn("reject_reason", _reason(topic)))


def merge_insert(spark, df, path, key):
    """Insert-only idempotent : une clé déjà présente n'est jamais réinsérée (rejeu après panne sans doublon)."""
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").save(path)
        return
    (DeltaTable.forPath(spark, path).alias("t").merge(df.alias("s"), f"t.{key} = s.{key}")
        .whenNotMatchedInsertAll().execute())


def upsert_keys(spark, df, path, keys):
    """Upsert idempotent d'un agrégat : rejouer un micro-batch réécrit les mêmes valeurs."""
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").save(path)
        return
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (DeltaTable.forPath(spark, path).alias("t").merge(df.alias("s"), cond)
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
