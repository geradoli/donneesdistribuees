"""Consommateur de contrôle : lit un topic, affiche des messages et la répartition par partition (justifie la clé)."""
import argparse, collections, json, uuid
from confluent_kafka import Consumer
from m5_common import BOOTSTRAP

ap = argparse.ArgumentParser()
ap.add_argument("topic", choices=["clicks", "orders", "payments"])
ap.add_argument("--max", type=int, default=2000)
ap.add_argument("--show", type=int, default=5)
a = ap.parse_args()
c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"m5-test-{uuid.uuid4().hex[:6]}",
              "auto.offset.reset": "earliest", "enable.auto.commit": False})
c.subscribe([a.topic])
n, parts, keys, idle = 0, collections.Counter(), collections.Counter(), 0
while n < a.max and idle < 8:
    m = c.poll(1.0)
    if m is None:
        idle += 1; continue
    if m.error():
        print(m.error()); continue
    idle = 0; n += 1
    parts[m.partition()] += 1
    keys[m.key().decode() if m.key() else None] += 1
    if n <= a.show:
        print(f"partition={m.partition()} offset={m.offset()} key={m.key()} value={m.value().decode()[:200]}")
c.close()
print(f"\n{n} messages lus sur '{a.topic}'")
print("répartition par partition :", dict(sorted(parts.items())))
top = keys.most_common(3)
print("clés les plus fréquentes  :", [(k, f"{v / max(n, 1):.1%}") for k, v in top])
