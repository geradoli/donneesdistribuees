"""Configuration commune du lakehouse (Delta Lake sur Spark)."""
import os
from datetime import datetime

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

LAKE = os.path.abspath(os.environ.get("LAKE_PATH", "./lake"))
RAW = os.path.abspath(os.environ.get("RAW_PATH", "./donnees_brutes"))

EVENT_TYPES = ["view", "add_to_cart", "remove_from_cart", "purchase"]
ORDER_STATUS = ["payee", "en_attente", "annulee", "remboursee"]
PAYMENT_STATUS = ["valide", "rembourse", "echoue", "en_cours"]


def p(layer: str, table: str) -> str:
    """Chemin d'une table du lakehouse : lake/<bronze|silver|gold>/<table>."""
    return f"{LAKE}/{layer}/{table}"


def get_spark(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "16"))
        .config("spark.sql.session.timeZone", "UTC")
        # CORRECTED : un horodatage invalide ("2026-13-45 99:00:00") donne NULL au lieu d'être interprété
        # de façon permissive par l'ancien parseur (ou de lever une exception)
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def upsert(spark, df, path, key, partition_by=None, latest_wins=False):
    """Écriture idempotente : MERGE sur la clé métier.

    - latest_wins=False : insert-only (les événements sont immuables) ;
    - latest_wins=True  : la ligne la plus récemment ingérée remplace l'ancienne.
    """
    if not DeltaTable.isDeltaTable(spark, path):
        w = df.write.format("delta")
        if partition_by:
            w = w.partitionBy(*partition_by)
        w.save(path)
        return
    m = DeltaTable.forPath(spark, path).alias("t").merge(df.alias("s"), f"t.{key} = s.{key}")
    if latest_wins:
        m = m.whenMatchedUpdateAll(condition="s._ingest_ts > t._ingest_ts")
    m.whenNotMatchedInsertAll().execute()


def already_present(spark, df, path, key) -> int:
    """Nombre de lignes de df dont la clé existe déjà dans la table (doublons inter-batchs)."""
    if not DeltaTable.isDeltaTable(spark, path):
        return 0
    existing = spark.read.format("delta").load(path).select(key)
    return df.join(existing, key, "left_semi").count()


def log_quality(spark, batch_id, table, n_in, n_dup, n_rej, n_valid):
    schema = ("run_ts timestamp, batch_id string, table_name string, "
              "bronze_rows long, duplicates long, rejected long, valid_rows long")
    (spark.createDataFrame([(datetime.now(), batch_id, table, n_in, n_dup, n_rej, n_valid)], schema)
     .write.format("delta").mode("append").save(p("silver", "_quality_report")))
