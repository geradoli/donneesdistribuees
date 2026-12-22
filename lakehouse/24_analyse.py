"""Analyse d'un run : pertes, doublons, rejets, latence, débit, agrégats, tardifs, reprise. Écrit un JSON + une ligne CSV."""
import argparse, csv, glob, json, os, statistics
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from config import get_spark, p
from m5_common import OUT, TOPIC_SPEC

ap = argparse.ArgumentParser()
ap.add_argument("--tag", required=True, help="étiquette du producteur")
ap.add_argument("--jobs", nargs="*", default=None, help="étiquettes des jobs Spark (fichiers progress_*.jsonl)")
ap.add_argument("--label", default="")
ap.add_argument("--recovery-tag", default=None, help="étiquette du job redémarré après panne")
a = ap.parse_args()
spark = get_spark("m5-analyse")
man = json.load(open(f"{OUT}/producteur_{a.tag}.json"))
exists = lambda t: DeltaTable.isDeltaTable(spark, p("stream", t))
rd = lambda t: spark.read.format("delta").load(p("stream", t))
R = {"label": a.label or a.tag, "tag": a.tag, "rate": man["params"]["rate"], "ramp_to": man["params"]["ramp_to"],
     "duree_s": man["elapsed_s"], "messages_publies": man["messages_total"],
     "debit_reel_msgs_s": man["debit_reel_msgs_s"], "debit_reel_clics_s": man["debit_reel_clics_s"]}
print(f"\n=== Run {a.tag} : {man['messages_total']} messages en {man['elapsed_s']} s ({man['debit_reel_msgs_s']} msg/s) ===")

# ---- 1. Pertes, doublons restants, rejets, latence, tardifs (par topic)
for topic, spec in TOPIC_SPEC.items():
    m, idc = man["topics"][topic], spec["id"]
    if not exists(spec["table"]):
        print(f"[{topic}] table absente"); continue
    df = rd(spec["table"]).filter(F.col(idc).startswith(f"{a.tag}-")).cache()
    n, nd = df.count(), df.select(idc).distinct().count()
    lat = df.withColumn("lat_ms", F.col("sink_ts_ms") - F.col("publish_ts_ms"))
    q = lat.approxQuantile("lat_ms", [0.5, 0.95, 0.99], 0.001) if n else [None] * 3
    late = df.filter("is_too_late").count()
    n_dl = 0
    if exists(f"dead_letter_{topic}"):
        lo, hi = man["start_ms"] / 1000 - 2, man["end_ms"] / 1000 + 2
        n_dl = rd(f"dead_letter_{topic}").filter((F.col("kafka_ts").cast("double") >= lo) & (F.col("kafka_ts").cast("double") <= hi)).count()
    R[topic] = {"uniques_valides_publies": m["unique_valid"], "lignes_table": n, "ids_distincts": nd,
                "pertes": m["unique_valid"] - nd, "doublons_restants": n - nd,
                "doublons_envoyes": m["dup_sent"], "invalides_envoyes": m["invalid_sent"], "dead_letter": n_dl,
                "tardifs_envoyes": m["late_sent"], "tardifs_au_dela_watermark_envoyes": m["late_beyond_wm"],
                "tardifs_marques_table": late, "latence_p50_s": round(q[0] / 1000, 2) if n else None,
                "latence_p95_s": round(q[1] / 1000, 2) if n else None, "latence_p99_s": round(q[2] / 1000, 2) if n else None}
    print(f"[{topic}] publiés(uniques valides)={m['unique_valid']} table={n} distincts={nd} PERTES={m['unique_valid'] - nd} "
          f"DOUBLONS_RESTANTS={n - nd} | dead-letter={n_dl}/{m['invalid_sent']} invalides | tardifs marqués={late}/{m['late_sent']} "
          f"| latence p50/p95/p99 = {R[topic]['latence_p50_s']}/{R[topic]['latence_p95_s']}/{R[topic]['latence_p99_s']} s")
    if topic == "clicks":
        top = df.groupBy("product_id").count().orderBy(F.desc("count")).first()
        R["part_produit_dominant"] = round(top["count"] / n, 3) if n else None
        clicks_on_time = n - late
    if topic == "payments":
        exp_amt = df.filter("statut = 'valide' and not is_too_late").agg(F.round(F.sum("montant"), 2)).first()[0] or 0.0

# ---- 2. Cohérence des agrégats avec les événements propres (hors événements trop tardifs)
if exists("clics_par_produit_1min"):
    obs = rd("clics_par_produit_1min").agg(F.sum("nb_interactions")).first()[0] or 0
    R["agg_clics"] = {"attendu_hors_tardifs": clicks_on_time, "observe": obs, "ecart": obs - clicks_on_time}
    print(f"[agg clics 1 min] attendu (non tardifs)={clicks_on_time} observé={obs} écart={obs - clicks_on_time}")
if exists("paiements_5min"):
    obs = rd("paiements_5min").agg(F.round(F.sum("montant_valide"), 2)).first()[0] or 0.0
    R["agg_paiements"] = {"attendu_hors_tardifs": exp_amt, "observe": obs, "ecart": round(obs - exp_amt, 2)}
    print(f"[agg paiements 5 min] attendu (non tardifs)={exp_amt} observé={obs} écart={round(obs - exp_amt, 2)}")
print("NB : l'écart se concentre sur les événements proches du seuil (le watermark global diffère du retard Kafka par événement).")

# ---- 3. Rejeux de micro-batchs (preuve du comportement at-least-once côté source)
if exists("_batch_metrics"):
    mt = rd("_batch_metrics").filter(F.col("ts_ms") >= man["start_ms"] - 120000)
    rep = mt.groupBy("topic", "batch_id").count().filter("count > 1").count()
    R["micro_batchs_rejoues"] = rep
    print(f"[reprise] micro-batchs exécutés plusieurs fois (rejeu après panne) : {rep}")

# ---- 4. Progression Spark : débit traité, durée de batch, lag, lignes écartées par le watermark
files = [f"{OUT}/progress_{j}.jsonl" for j in a.jobs] if a.jobs else glob.glob(f"{OUT}/progress_*.jsonl")
rows = [json.loads(l) for f in files if os.path.exists(f) for l in open(f)]
byq = {}
for r in rows:
    if r.get("name"):
        byq.setdefault(r["name"], []).append(r)
R["streaming"] = {}
for name, rs in sorted(byq.items()):
    act = [r for r in rs if (r["numInputRows"] or 0) > 0]
    proc = [r["processedRowsPerSecond"] for r in act if r["processedRowsPerSecond"]]
    s = {"micro_batchs": len(rs), "lignes_lues": sum(r["numInputRows"] or 0 for r in rs),
         "debit_traite_median_lignes_s": round(statistics.median(proc), 1) if proc else None,
         "debit_traite_max_lignes_s": round(max(proc), 1) if proc else None,
         "duree_batch_mediane_ms": statistics.median([r["trigger_ms"] for r in act]) if act else None,
         "duree_batch_max_ms": max([r["trigger_ms"] for r in act], default=None),
         "lag_max_messages": max([r["lag_total"] for r in rs if r["lag_total"] is not None], default=None),
         "lignes_ecartees_par_watermark": sum(r["dropped_by_watermark"] or 0 for r in rs)}
    R["streaming"][name] = s
    print(f"[spark:{name}] {s}")

# ---- 5. Temps de récupération après panne
if a.recovery_tag:
    f = f"{OUT}/progress_{a.recovery_tag}.jsonl"
    rs = [json.loads(l) for l in open(f)]
    start = next(r["ts_ms"] for r in rs if r.get("event") == "job_start")
    ev = [r for r in rs if r.get("name") == "clicks_events"]
    first = next((r for r in ev if (r["numInputRows"] or 0) > 0), None)
    zero = next((r for r in ev if r["lag_total"] == 0 and (r["numInputRows"] or 0) >= 0 and first and r["ts_ms"] >= first["ts_ms"]), None)
    R["recuperation"] = {"redemarrage_vers_1er_batch_s": round((first["ts_ms"] - start) / 1000, 1) if first else None,
                         "retard_au_1er_batch_messages": first["lag_total"] if first else None,
                         "redemarrage_vers_retard_nul_s": round((zero["ts_ms"] - start) / 1000, 1) if zero else None}
    print("[récupération]", R["recuperation"])

json.dump(R, open(f"{OUT}/m5_{a.label or a.tag}.json", "w"), indent=2, default=str)
flat = {"label": R["label"], "rate": R["rate"], "ramp_to": R["ramp_to"], "debit_reel_clics_s": R["debit_reel_clics_s"],
        "debit_traite_median_clicks_events": (R["streaming"].get("clicks_events") or {}).get("debit_traite_median_lignes_s"),
        "latence_clicks_p50_s": R.get("clicks", {}).get("latence_p50_s"), "latence_clicks_p95_s": R.get("clicks", {}).get("latence_p95_s"),
        "latence_clicks_p99_s": R.get("clicks", {}).get("latence_p99_s"),
        "lag_max": (R["streaming"].get("clicks_events") or {}).get("lag_max_messages"),
        "pertes_clicks": R.get("clicks", {}).get("pertes"), "doublons_restants_clicks": R.get("clicks", {}).get("doublons_restants"),
        "pertes_payments": R.get("payments", {}).get("pertes"), "doublons_restants_payments": R.get("payments", {}).get("doublons_restants")}
syn = f"{OUT}/m5_synthese.csv"
new = not os.path.exists(syn)
with open(syn, "a", newline="") as fh:
    w = csv.DictWriter(fh, fieldnames=list(flat)); new and w.writeheader(); w.writerow(flat)
print(f"\n[résultats] {OUT}/m5_{a.label or a.tag}.json et {syn}")
