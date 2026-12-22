"""Gestion des topics Kafka : create | describe | delete | reset.

Clés de partitionnement (justification) :
  clicks   -> product_id : toutes les interactions d'un produit sur la même partition (ordre par produit,
              agrégation par produit locale). Risque : hot spot si un produit domine (voir scénario skew).
  orders   -> order_id   : répartition uniforme, ordre par commande.
  payments -> order_id   : un paiement atterrit sur la MÊME partition que sa commande (co-partitionnement,
              ordre commande -> paiement préservé, jointure ultérieure possible sans re-partitionner).
Réplication : facteur 1 (broker unique) -> aucune tolérance à la panne du broker ; à documenter dans le rapport.
"""
import argparse, time
from confluent_kafka.admin import AdminClient, NewTopic
from m5_common import BOOTSTRAP, TOPIC_SPEC

ap = argparse.ArgumentParser()
ap.add_argument("action", choices=["create", "describe", "delete", "reset"])
ap.add_argument("--partitions", type=int, default=None, help="défaut : 3 par topic")
ap.add_argument("--replication", type=int, default=1)
a = ap.parse_args()
admin = AdminClient({"bootstrap.servers": BOOTSTRAP})


def existing():
    return set(admin.list_topics(timeout=10).topics)


def wait(futs):
    for t, f in futs.items():
        try:
            f.result()
        except Exception as e:
            print(f"  {t}: {e}")


def delete():
    names = [t for t in TOPIC_SPEC if t in existing()]
    if names:
        wait(admin.delete_topics(names, operation_timeout=30))
        for _ in range(30):                                   # attend la disparition effective
            if not set(names) & existing():
                break
            time.sleep(1)
    print("topics supprimés :", names)


def create():
    new = [NewTopic(t, num_partitions=a.partitions or s["partitions"], replication_factor=a.replication,
                    config={"retention.ms": "86400000"}) for t, s in TOPIC_SPEC.items() if t not in existing()]
    if new:
        wait(admin.create_topics(new))
    print("topics créés :", [n.topic for n in new])


def describe():
    md = admin.list_topics(timeout=10)
    for t in TOPIC_SPEC:
        if t not in md.topics:
            print(f"{t}: absent"); continue
        print(f"{t} (clé = {TOPIC_SPEC[t]['key']})")
        for pid, pm in sorted(md.topics[t].partitions.items()):
            print(f"   partition {pid}: leader={pm.leader} replicas={pm.replicas} isr={pm.isrs}")


{"create": create, "describe": describe, "delete": delete, "reset": lambda: (delete(), create())}[a.action]()
