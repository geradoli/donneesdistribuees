"""MISSION 5 : Spark Structured Streaming sur Kafka -> Delta.

5 requêtes (une par flux) :
  clicks_events / orders_events / payments_events : validation, déduplication, événements tardifs marqués,
        rejets en dead-letter, écriture idempotente (MERGE insert-only) dans lake/stream/*_clean.
  clicks_agg   : interactions par produit, fenêtre 1 minute (temps événement, watermark, dédup, état)
  payments_agg : montant des paiements 'valide', fenêtre 5 minutes
Les agrégats sont écrits en mode 'update' puis upsertés dans Delta (idempotent en cas de rejeu).
"""
import argparse, json, os, signal, threading, time
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from m5_common import (CKPT_ROOT, OUT, TOPIC_SPEC, get_spark_stream, kafka_stream, merge_insert, parse, upsert_keys)
from config import p

ap = argparse.ArgumentParser()
ap.add_argument("--tag", required=True, help="étiquette de l'exécution (fichiers de progression)")
ap.add_argument("--starting", default="earliest", choices=["earliest", "latest"])
ap.add_argument("--trigger", type=float, default=5, help="intervalle de micro-batch (s)")
ap.add_argument("--watermark-s", type=int, default=120, help="retard admissible (s)")
ap.add_argument("--max-offsets", type=int, default=None, help="maxOffsetsPerTrigger (contre-pression)")
ap.add_argument("--queries", nargs="+", default=["clicks_events", "orders_events", "payments_events", "clicks_agg", "payments_agg"])
ap.add_argument("--stop-after", type=float, default=None, help="arrêt propre N s après le démarrage effectif")
ap.add_argument("--crash-after", type=float, default=None, help="SIGKILL N s après le démarrage effectif (panne brutale)")
a = ap.parse_args()
PROG = f"{OUT}/progress_{a.tag}.jsonl"
log = lambda d: open(PROG, "a").write(json.dumps(d) + "\n")
log({"event": "job_start", "ts_ms": int(time.time() * 1000), "args": vars(a)})


class Progress(StreamingQueryListener):
    """Écrit une ligne JSON par micro-batch : débit, durée, watermark, retard Kafka (lag), état, lignes écartées."""
    def onQueryStarted(self, e): pass
    def onQueryIdle(self, e): pass
    def onQueryTerminated(self, e): pass

    def onQueryProgress(self, e):
        d = json.loads(e.progress.json)
        src = (d.get("sources") or [{}])[0]
        obj = lambda o: json.loads(o) if isinstance(o, str) else (o or {})
        tot = lambda o: sum(int(v) for t in obj(o).values() for v in t.values())
        lag = tot(src.get("latestOffset")) - tot(src.get("endOffset")) if src.get("latestOffset") and src.get("endOffset") else None
        ops = d.get("stateOperators") or []
        log({"ts_ms": int(time.time() * 1000), "name": d.get("name"), "batchId": d.get("batchId"),
             "numInputRows": d.get("numInputRows"), "inputRowsPerSecond": d.get("inputRowsPerSecond"),
             "processedRowsPerSecond": d.get("processedRowsPerSecond"),
             "trigger_ms": (d.get("durationMs") or {}).get("triggerExecution"),
             "addBatch_ms": (d.get("durationMs") or {}).get("addBatch"),
             "watermark": (d.get("eventTime") or {}).get("watermark"), "lag_total": lag,
             "state_rows": sum(o.get("numRowsTotal", 0) for o in ops),
             "dropped_by_watermark": sum(o.get("numRowsDroppedByWatermark", 0) for o in ops)})


spark = get_spark_stream("m5-streaming")
spark.sparkContext.setLogLevel("WARN")
spark.streams.addListener(Progress())
WM = f"{a.watermark_s} seconds"
TRIG = f"{a.trigger} seconds"


def events_batch(topic):
    spec, key = TOPIC_SPEC[topic], TOPIC_SPEC[topic]["id"]
    path, dl_path = p("stream", spec["table"]), p("stream", f"dead_letter_{topic}")

    def fn(df, batch_id):
        t0 = time.time(); sink_ms = int(t0 * 1000)      # "instant d'écriture" du micro-batch (définition de la latence)
        df = df.cache(); n_in = df.count()
        valid, bad = df.filter("reject_reason is null"), df.filter("reject_reason is not null")
        clean = (valid.dropDuplicates([key])
                 .withColumn("retard_s", F.round(F.col("kafka_ts").cast("double") - F.col("event_time").cast("double"), 3))
                 .select(key, *spec["cols"], "event_time", "publish_ts_ms", "kafka_ts", "retard_s",
                         (F.col("retard_s") > a.watermark_s).alias("is_too_late"),   # serait écarté d'une fenêtre par le watermark
                         F.lit(sink_ms).alias("sink_ts_ms"),
                         F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset")).cache())
        n_valid, n_clean = valid.count(), clean.count()
        from delta.tables import DeltaTable
        n_new = (clean.join(spark.read.format("delta").load(path).select(key), key, "left_anti").count()
                 if DeltaTable.isDeltaTable(spark, path) else n_clean)
        merge_insert(spark, clean, path, key)
        n_bad = n_in - n_valid
        if n_bad:
            merge_insert(spark, bad.select(F.concat_ws(":", F.lit(topic), "partition", "offset").alias("dl_key"),
                                           F.lit(topic).alias("topic"), F.col("partition").alias("kafka_partition"),
                                           F.col("offset").alias("kafka_offset"), "raw_value", "reject_reason", "kafka_ts",
                                           F.lit(sink_ms).alias("sink_ts_ms")), dl_path, "dl_key")
        spark.createDataFrame([(topic, int(batch_id), sink_ms, n_in, n_valid, n_bad, n_valid - n_clean, n_clean - n_new, n_new,
                                round(time.time() - t0, 3))],
                              "topic string, batch_id long, ts_ms long, n_in long, n_valid long, n_invalid long, "
                              "dup_in_batch long, dup_vs_existing long, n_inserted long, duree_s double"
                              ).write.format("delta").mode("append").save(p("stream", "_batch_metrics"))
        print(f"[{topic}] batch {batch_id}: in={n_in} invalides={n_bad} doublons={n_valid - n_clean + n_clean - n_new} insérés={n_new}")
        df.unpersist(); clean.unpersist()
    return fn


def agg_batch(table, keys):
    def fn(df, batch_id):
        upsert_keys(spark, df.withColumn("write_ts_ms", F.lit(int(time.time() * 1000))), p("stream", table), keys)
    return fn


def start(name, df, fn, update=False):
    w = df.writeStream.queryName(name).foreachBatch(fn).trigger(processingTime=TRIG) \
          .option("checkpointLocation", f"{CKPT_ROOT}/{name}")
    return (w.outputMode("update") if update else w).start()


queries = []
for t in ["clicks", "orders", "payments"]:
    if f"{t}_events" in a.queries:
        queries.append(start(f"{t}_events", parse(kafka_stream(spark, t, a.starting, a.max_offsets), t), events_batch(t)))

if "clicks_agg" in a.queries:
    v = parse(kafka_stream(spark, "clicks", a.starting, a.max_offsets), "clicks").filter("reject_reason is null")
    agg = (v.withWatermark("event_time", WM)                                   # retard admissible
            .dropDuplicates(["event_id", "event_time"])                        # idempotence : état purgé par le watermark
            .groupBy(F.window("event_time", "1 minute").alias("w"), "product_id")
            .agg(F.count("*").alias("nb_interactions"),
                 F.sum((F.col("event_type") == "view").cast("int")).alias("nb_vues"),
                 F.sum((F.col("event_type") == "add_to_cart").cast("int")).alias("nb_paniers"),
                 F.sum((F.col("event_type") == "purchase").cast("int")).alias("nb_achats"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "product_id",
                    "nb_interactions", "nb_vues", "nb_paniers", "nb_achats"))
    queries.append(start("clicks_agg", agg, agg_batch("clics_par_produit_1min", ["window_start", "product_id"]), update=True))

if "payments_agg" in a.queries:
    v = (parse(kafka_stream(spark, "payments", a.starting, a.max_offsets), "payments")
         .filter("reject_reason is null and statut = 'valide'"))
    agg = (v.withWatermark("event_time", WM)
            .dropDuplicates(["payment_id", "event_time"])
            .groupBy(F.window("event_time", "5 minutes").alias("w"))
            .agg(F.count("*").alias("nb_paiements_valides"), F.round(F.sum("montant"), 2).alias("montant_valide"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "nb_paiements_valides", "montant_valide"))
    queries.append(start("payments_agg", agg, agg_batch("paiements_5min", ["window_start"]), update=True))

t0 = time.time()
while time.time() - t0 < 120 and not all(q.lastProgress for q in queries):     # attend le démarrage effectif
    time.sleep(1)
open(f"{OUT}/ready_{a.tag}", "w").write(str(time.time()))
log({"event": "ready", "ts_ms": int(time.time() * 1000)})
print(f"[job {a.tag}] prêt : {[q.name for q in queries]} | Spark UI : http://localhost:4040/StreamingQuery/")
if a.crash_after:
    threading.Timer(a.crash_after, lambda: os.kill(os.getpid(), signal.SIGKILL)).start()
try:
    spark.streams.awaitAnyTermination(a.stop_after)
finally:
    for q in queries:
        if q.isActive:
            q.stop()
    spark.stop()
