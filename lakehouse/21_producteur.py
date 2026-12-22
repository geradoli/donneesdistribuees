"""Producteur Kafka : événements JSON (clicks, orders, payments) avec scénarios paramétrables.

Scénarios (combinables) : débit constant ou croissant (--ramp-to), événements tardifs (--late-*),
doublons (--dup-frac), données invalides (--invalid-frac), data skew (--skew-frac).
Un manifeste JSON (vérité terrain) est écrit dans resultats/producteur_<tag>.json.
"""
import argparse, csv, json, os, random, time
from datetime import datetime, timezone
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
OUT = os.environ.get("RESULTS_PATH", "./resultats")
os.makedirs(OUT, exist_ok=True)

ap = argparse.ArgumentParser()
ap.add_argument("--rate", type=float, default=100, help="clics/s (débit de départ)")
ap.add_argument("--ramp-to", type=float, default=None, help="débit final : montée linéaire sur la durée")
ap.add_argument("--duration", type=float, default=60)
ap.add_argument("--orders-ratio", type=float, default=0.1, help="commandes par clic (kit : ~0,1)")
ap.add_argument("--late-frac", type=float, default=0.0)
ap.add_argument("--late-min", type=float, default=30, help="retard minimal (s) des événements tardifs")
ap.add_argument("--late-max", type=float, default=600)
ap.add_argument("--dup-frac", type=float, default=0.0)
ap.add_argument("--invalid-frac", type=float, default=0.0)
ap.add_argument("--skew-frac", type=float, default=0.0)
ap.add_argument("--hot-product", default="P00042")
ap.add_argument("--watermark-s", type=float, default=120, help="seuil servant à classer un retard comme 'au-delà du watermark'")
ap.add_argument("--raw", default=os.environ.get("RAW_PATH", "./donnees_brutes"))
ap.add_argument("--seed", type=int, default=42)
ap.add_argument("--tag", default=datetime.now().strftime("r%H%M%S"))
ap.add_argument("--dry-run", action="store_true", help="n'envoie rien (test du générateur)")
a = ap.parse_args()
rnd = random.Random(a.seed)


def ids(name, col, fallback):
    f = f"{a.raw}/{name}.csv"
    return [r[col] for r in csv.DictReader(open(f)) if r.get(col)] if os.path.isfile(f) else fallback


USERS = ids("clients", "user_id", [f"U{i:06d}" for i in range(1, 1001)])
PRODUCTS = ids("produits", "product_id", [f"P{i:05d}" for i in range(1, 101)])
iso = lambda ms: datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{int(ms) % 1000:03d}Z"

stats = {t: dict(sent=0, unique_valid=0, dup_sent=0, invalid_sent=0, late_sent=0, late_beyond_wm=0,
                 delivered=0, delivery_errors=0) for t in ["clicks", "orders", "payments"]}
stats["payments"]["amount_valide_total"] = 0.0
stats["payments"]["amount_valide_late_beyond_wm"] = 0.0


class Fake:                                           # producteur factice pour --dry-run
    def produce(self, topic, key=None, value=None, callback=None):
        callback and callback(None, None)
    def poll(self, t=0): return 0
    def flush(self, t=0): return 0


if a.dry_run:
    prod = Fake()
else:
    from confluent_kafka import Producer
    prod = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "acks": "all",
                     "linger.ms": 20, "compression.type": "lz4", "queue.buffering.max.messages": 500000})


def send(topic, key, value):
    def cb(err, msg):
        stats[topic]["delivery_errors" if err else "delivered"] += 1
    while True:
        try:
            prod.produce(topic, key=key, value=value, callback=cb); break
        except BufferError:
            prod.poll(0.2)
    stats[topic]["sent"] += 1


def event_time(now_ms, topic=None):
    """Temps événement : maintenant, ou retardé. Renvoie (ms, au-delà du watermark, tardif)."""
    if rnd.random() < a.late_frac:
        d = rnd.uniform(a.late_min, a.late_max)
        return now_ms - d * 1000, d > a.watermark_s, True
    return now_ms, False, False


def emit(topic, key, payload, valid_fields, late=False, late_beyond=False, amount=None):
    """Envoie un événement valide ou, avec probabilité invalid_frac, une version corrompue ; puis un doublon éventuel."""
    s = stats[topic]
    if rnd.random() < a.invalid_frac:
        s["invalid_sent"] += 1
        bad = dict(payload)
        kind = rnd.choice(["json", "champ", "valeur", "date"])
        if kind == "json":
            send(topic, key, json.dumps(payload)[:rnd.randint(10, 40)]); return
        if kind == "champ":
            bad[valid_fields["required"]] = None
        elif kind == "valeur":
            bad.update(valid_fields["bad_value"])
        else:
            bad[valid_fields["ts"]] = "not-a-date"
        send(topic, key, json.dumps(bad)); return
    value = json.dumps(payload)
    send(topic, key, value)
    s["unique_valid"] += 1
    s["late_sent"] += late                            # les retards ne sont comptés que pour les événements valides
    s["late_beyond_wm"] += late_beyond
    if amount is not None:
        s["amount_valide_total"] += amount
        s["amount_valide_late_beyond_wm"] += amount if late_beyond else 0
    if rnd.random() < a.dup_frac:                     # réémission du même message (mêmes identifiants)
        send(topic, key, value); s["dup_sent"] += 1


n_ev = n_ord = 0
t0 = time.time(); next_tick = t0; carry = oc = 0.0; TICK = 0.05
while time.time() - t0 < a.duration:
    el = time.time() - t0
    rate = a.rate + ((a.ramp_to - a.rate) * el / a.duration if a.ramp_to else 0)
    carry += rate * TICK; n = int(carry); carry -= n
    oc += n * a.orders_ratio; no = int(oc); oc -= no
    now = time.time() * 1000
    for _ in range(n):
        n_ev += 1
        u = rnd.choice(USERS)
        p = a.hot_product if rnd.random() < a.skew_frac else rnd.choice(PRODUCTS)
        ev_ms, beyond, late = event_time(now)
        pl = {"event_id": f"{a.tag}-E{n_ev:010d}", "user_id": u, "product_id": p, "session_id": f"S{u[1:]}{rnd.randint(0, 9)}",
              "event_type": rnd.choices(["view", "add_to_cart", "remove_from_cart", "purchase"], [70, 15, 5, 10])[0],
              "event_ts": iso(ev_ms), "publish_ts_ms": int(now)}
        emit("clicks", p, pl, {"required": "product_id", "bad_value": {"event_type": "hover"}, "ts": "event_ts"}, late, beyond)
    for _ in range(no):
        n_ord += 1
        u, montant = rnd.choice(USERS), round(rnd.uniform(5, 800), 2)
        statut = rnd.choices(["payee", "en_attente", "annulee", "remboursee"], [70, 10, 12, 8])[0]
        oid = f"{a.tag}-O{n_ord:09d}"
        ev_ms, beyond, late = event_time(now)
        emit("orders", oid, {"order_id": oid, "user_id": u, "montant": montant, "statut": statut,
                             "date_commande": iso(ev_ms), "nb_articles": rnd.randint(1, 5), "publish_ts_ms": int(now)},
             {"required": "order_id", "bad_value": {"montant": -1.0}, "ts": "date_commande"}, late, beyond)
        if statut != "en_attente":                    # paiement associé, même clé (order_id) => même partition
            pst = {"payee": "valide", "annulee": "echoue", "remboursee": "rembourse"}[statut]
            ev_ms, beyond, late = event_time(now)
            emit("payments", oid, {"payment_id": f"{a.tag}-P{n_ord:09d}", "order_id": oid, "montant": montant, "statut": pst,
                                   "moyen": rnd.choice(["carte", "paypal", "virement"]), "date_paiement": iso(ev_ms),
                                   "publish_ts_ms": int(now)},
                 {"required": "payment_id", "bad_value": {"montant": -5.0}, "ts": "date_paiement"},
                 late=late, late_beyond=beyond, amount=montant if pst == "valide" else None)
    prod.poll(0)
    next_tick += TICK
    time.sleep(max(0, next_tick - time.time()))
prod.flush(60)
el = time.time() - t0
total = sum(s["sent"] for s in stats.values())
man = {"tag": a.tag, "params": vars(a), "start_ms": int(t0 * 1000), "end_ms": int(time.time() * 1000),
       "elapsed_s": round(el, 2), "messages_total": total, "debit_reel_msgs_s": round(total / el, 1),
       "debit_reel_clics_s": round(stats["clicks"]["sent"] / el, 1), "topics": stats}
if not a.dry_run:
    json.dump(man, open(f"{OUT}/producteur_{a.tag}.json", "w"), indent=2)
print(json.dumps({k: man[k] for k in ["tag", "elapsed_s", "messages_total", "debit_reel_msgs_s", "debit_reel_clics_s"]}))
print(json.dumps(stats, indent=1))
