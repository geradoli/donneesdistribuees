"""Utilitaires Mission 4 : lecture, indicateurs, mesure (durée + métriques Spark UI), médiane, export CSV."""
import contextlib, csv, io, json, os, platform, statistics, time, urllib.request
from pyspark.sql import Window, functions as F
from config import p

OUT = os.environ.get("RESULTS_PATH", "./resultats")
os.makedirs(f"{OUT}/plans", exist_ok=True)

# Configurations de référence (AQE désactivé pour que le plan physique soit celui que l'on analyse)
CONF_REF = {"spark.sql.adaptive.enabled": "false", "spark.sql.autoBroadcastJoinThreshold": "-1",
            "spark.sql.join.preferSortMergeJoin": "true"}


def rd(spark, layer, table):
    return spark.read.format("delta").load(p(layer, table))


# ------------------------------------------------------------------ indicateurs métier (Spark DataFrame)
def indicators(spark, date_to=None):
    """3 indicateurs : CA des commandes payées, nombre de commandes, popularité des produits.

    date_to (exclu) permet de faire varier le volume de données traité (test de scalabilité).
    """
    cmd, pay, ev, lig, prod = (rd(spark, "silver", t) for t in
                               ["commandes", "paiements", "interactions", "lignes_commande", "produits"])
    if date_to:
        cmd = cmd.filter(F.col("order_date") < date_to)
        pay = pay.filter(F.col("payment_date") < date_to)
        ev = ev.filter(F.col("event_date") < date_to)
    # Un paiement réémis a le même payment_id : on déduplique AVANT d'agréger (jamais compté deux fois)
    pay_ok = pay.dropDuplicates(["payment_id"]).filter(F.col("statut") == "valide")
    paid = pay_ok.groupBy("order_id").agg(F.sum("montant").alias("paid_amount"))
    cmd_paid = cmd.filter(F.col("statut") == "payee").join(paid, "order_id")

    ca_jour = cmd_paid.groupBy("order_date").agg(
        F.count("*").alias("nb_commandes_payees"), F.round(F.sum("paid_amount"), 2).alias("ca_paye"))
    cmd_statut = cmd.groupBy("order_date", "statut").agg(F.count("*").alias("nb_commandes"))

    vol = ev.groupBy("product_id").agg(
        *[F.sum((F.col("event_type") == k).cast("int")).alias(c)
          for k, c in [("view", "nb_vues"), ("add_to_cart", "nb_paniers"), ("purchase", "nb_achats")]])
    qty = (lig.join(cmd_paid.select("order_id"), "order_id").groupBy("product_id")
              .agg(F.sum("quantite").alias("quantite_vendue"),
                   F.round(F.sum(F.col("quantite") * F.col("prix_unitaire")), 2).alias("ca_produit")))
    pop = (vol.join(prod.select("product_id", "categorie"), "product_id").join(qty, "product_id", "left")
           .fillna(0, subset=["quantite_vendue", "ca_produit"])
           .withColumn("score_popularite", F.col("nb_vues") + 3 * F.col("nb_paniers") + 5 * F.col("nb_achats"))
           .withColumn("rang", F.rank().over(Window.orderBy(F.desc("score_popularite")))))
    return {"ca_jour": ca_jour, "commandes_statut": cmd_statut, "popularite": pop}


# ------------------------------------------------------------------ mesure
def _ui(spark):
    url = spark.sparkContext.uiWebUrl
    if not url:
        return None
    return f"http://localhost:{url.rsplit(':', 1)[1]}/api/v1/applications/{spark.sparkContext.applicationId}"


def _get(base, path):
    with urllib.request.urlopen(base + path, timeout=15) as r:
        return json.load(r)


def measure(spark, dfs):
    """Exécute entièrement un (ou plusieurs) DataFrame via le sink 'noop' et lit les métriques de l'API Spark UI."""
    dfs = dfs if isinstance(dfs, list) else [dfs]
    m = {k: 0 for k in ["duration_s", "n_stages", "n_tasks", "shuffle_read_mb", "shuffle_write_mb",
                        "task_max_ms", "task_median_ms", "task_ratio", "rec_max", "rec_median", "rec_ratio"]}
    base, first = _ui(spark), -1
    try:
        if base:
            first = max([s["stageId"] for s in _get(base, "/stages")], default=-1)
    except Exception:
        base = None
    t0 = time.perf_counter()
    for d in dfs:
        d.write.format("noop").mode("overwrite").save()
    m["duration_s"] = round(time.perf_counter() - t0, 3)
    if not base:
        return m
    time.sleep(2)                                   # la Spark UI met à jour ses métriques de façon asynchrone
    try:
        stages = [s for s in _get(base, "/stages") if s["stageId"] > first and s["status"] == "COMPLETE"]
        m["n_stages"] = len(stages)
        m["n_tasks"] = sum(s["numCompleteTasks"] for s in stages)
        m["shuffle_read_mb"] = round(sum(s["shuffleReadBytes"] for s in stages) / 1e6, 3)
        m["shuffle_write_mb"] = round(sum(s["shuffleWriteBytes"] for s in stages) / 1e6, 3)
        big = max(stages, key=lambda s: s["shuffleReadBytes"], default=None)   # stage qui lit le plus de shuffle
        if big and big["shuffleReadBytes"] > 0:
            tasks = _get(base, f"/stages/{big['stageId']}/{big['attemptId']}/taskList?length=100000")
            ok = [t for t in tasks if t.get("status") == "SUCCESS" and t.get("taskMetrics")]
            dur = [t["duration"] for t in ok]
            rec = [t["taskMetrics"]["shuffleReadMetrics"]["recordsRead"] for t in ok]
            if ok:
                m.update(task_max_ms=max(dur), task_median_ms=statistics.median(dur),
                         task_ratio=round(max(dur) / max(statistics.median(dur), 1), 2),
                         rec_max=max(rec), rec_median=statistics.median(rec),
                         rec_ratio=round(max(rec) / max(statistics.median(rec), 1), 2))
    except Exception as e:
        print(f"[mesure] métriques Spark UI indisponibles : {e}")
    return m


def bench(spark, label, make, repeats=3, extra=None):
    """1 exécution de chauffe (non comptée) puis `repeats` mesures ; renvoie la médiane de chaque indicateur."""
    measure(spark, make())
    runs = [measure(spark, make()) for _ in range(repeats)]
    med = {k: round(statistics.median(r[k] for r in runs), 3) for k in runs[0]}
    return {"test": label, **(extra or {}), **med, "durees_s": "|".join(str(r["duration_s"]) for r in runs)}


# ------------------------------------------------------------------ outils
@contextlib.contextmanager
def conf(spark, settings):
    """Applique des confs Spark SQL le temps d'un bloc, puis les restaure."""
    old = {k: spark.conf.get(k, None) for k in settings}
    for k, v in settings.items():
        spark.conf.set(k, v)
    try:
        yield
    finally:
        for k, v in old.items():
            spark.conf.unset(k) if v is None else spark.conf.set(k, v)


def plan_text(df, mode="formatted"):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode)
    return buf.getvalue()


def plan_summary(text):
    return {k: text.count(k) for k in ["Exchange", "SortMergeJoin", "BroadcastHashJoin", "ShuffledHashJoin",
                                       "HashAggregate", "Sort ["]}


def save_csv(name, rows):
    path = f"{OUT}/{name}.csv"
    keys = list(dict.fromkeys(k for r in rows for k in r))
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader(); w.writerows(rows)
    print(f"\n[résultats] {path}")


def env_info(spark):
    try:
        ram = round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1e9, 1)
    except Exception:
        ram = None
    info = {"os": platform.platform(), "cpu_logiques": os.cpu_count(), "ram_go": ram,
            "python": platform.python_version(), "spark": spark.version,
            "master": spark.sparkContext.master, "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions")}
    json.dump(info, open(f"{OUT}/environnement.json", "w"), indent=2)
    print("[environnement]", json.dumps(info))
    return info
