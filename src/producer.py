# Générateur de données FastFood.ma : historique, restaurants et flux Kafka
import argparse
import json
import os
import random
import time
from datetime import datetime, timedelta, timezone

CITIES = {
    "Casablanca": ("CAS", 33.5731, -7.5898),
    "Rabat": ("RAB", 34.0209, -6.8416),
    "Marrakech": ("MAR", 31.6295, -7.9811),
    "Tanger": ("TNG", 35.7595, -5.8340),
}
CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger", "poulet", "sandwich", "salades"]


def fmt(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def make_restaurants(out_dir):
    random.seed(42)
    path = os.path.join(out_dir, "restaurants.json")
    cities = list(CITIES)
    with open(path, "w", encoding="utf-8") as f:
        for i in range(1, 201):
            city = cities[(i - 1) % 4]
            _, lat, lon = CITIES[city]
            r = {
                "restaurant_id": "R-%03d" % i,
                "name": "Resto %d" % i,
                "city": city,
                "category": random.choice(CATEGORIES),
                "latitude": round(lat + random.uniform(-0.05, 0.05), 5),
                "longitude": round(lon + random.uniform(-0.05, 0.05), 5),
            }
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print("restaurants.json ecrit :", path, "(200 lignes)")


def make_history(out_dir, n):
    random.seed(7)
    with open(os.path.join(out_dir, "restaurants.json"), encoding="utf-8") as f:
        restos = [json.loads(line) for line in f if line.strip()]

    start = datetime(2026, 10, 15, 8, 0, 0, tzinfo=timezone.utc)
    base_n = int(n / 1.02)          # le reste (environ 2 %) sera des doublons
    events = []                      # (heure d'arrivee, evenement)
    i = 0
    while len(events) < base_n:
        i += 1
        r = random.choice(restos)
        city = r["city"]
        code = CITIES[city][0]
        customer = "C-%05d" % random.randint(1, 20000)
        amount = round(random.uniform(35, 350), 2)
        items = random.randint(1, 8)
        distance = round(random.uniform(0.5, 12), 1)
        courier = "L-%s-%02d" % (code, random.randint(1, 20))
        t = start + timedelta(seconds=random.randint(0, 30 * 24 * 3600))

        roll = random.random()
        if roll < 0.88:
            path = ["CREATED", "PICKED_UP", "DELIVERED"]
        elif roll < 0.94:
            path = ["CREATED", "CANCELLED"]
        else:
            path = ["CREATED", "PICKED_UP", "CANCELLED"]

        for status in path:
            ev = {
                "order_id": "ORD-%07d" % i,
                "restaurant_id": r["restaurant_id"],
                "customer_id": customer,
                "city": city,
                "status": status,
                "amount_mad": amount,
                "items_count": items,
                "distance_km": distance,
                "courier_id": courier,
                "event_time": fmt(t),
            }
            arrival = t
            if random.random() < 0.05:      # evenement en retard (livreur hors reseau)
                arrival = t + timedelta(minutes=random.randint(1, 15))
            events.append((arrival, ev))
            t += timedelta(minutes=random.randint(3, 25))

    events = events[:base_n]
    events += random.sample(events, n - base_n)     # doublons (meme order_id et meme status)
    events.sort(key=lambda x: x[0])

    out = os.path.join(out_dir, "orders_history.jsonl")
    with open(out, "w", encoding="utf-8") as f:
        for _, ev in events:
            f.write(json.dumps(ev, ensure_ascii=False) + "\n")
    print("orders_history.jsonl ecrit :", out, "(%d lignes)" % len(events))


def stream_kafka(rate, bootstrap, out_dir, max_events):
    try:
        from kafka import KafkaProducer
    except ImportError:
        raise SystemExit("Client Kafka absent : pip install kafka-python")

    with open(os.path.join(out_dir, "restaurants.json"), encoding="utf-8") as f:
        restos = [json.loads(line) for line in f if line.strip()]

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        linger_ms=20,
    )

    active = []        # commandes en cours : [commande, statuts restants]
    counter = 0
    sent = 0
    last_log = time.time()
    print("Envoi vers", bootstrap, "- topic orders -", rate, "evenements/s (Ctrl+C pour arreter)")
    try:
        while max_events == 0 or sent < max_events:
            if not active or random.random() < 0.4:
                counter += 1
                r = random.choice(restos)
                order = {
                    "order_id": "ORD-%07d" % random.randint(1000000, 9999999),
                    "restaurant_id": r["restaurant_id"],
                    "customer_id": "C-%05d" % random.randint(1, 20000),
                    "city": r["city"],
                    "amount_mad": round(random.uniform(35, 350), 2),
                    "items_count": random.randint(1, 8),
                    "distance_km": round(random.uniform(0.5, 12), 1),
                    "courier_id": "L-%s-%02d" % (CITIES[r["city"]][0], random.randint(1, 20)),
                }
                roll = random.random()
                if roll < 0.88:
                    rest = ["PICKED_UP", "DELIVERED"]
                elif roll < 0.94:
                    rest = ["CANCELLED"]
                else:
                    rest = ["PICKED_UP", "CANCELLED"]
                active.append([order, rest])
                if len(active) > 500:
                    active.pop(0)
                current, status = order, "CREATED"
            else:
                item = random.choice(active)
                current, status = item[0], item[1].pop(0)
                if not item[1]:
                    active.remove(item)

            now = datetime.now(timezone.utc)
            late = random.random() < 0.05           # evenement en retard (1 a 15 minutes)
            t = now - timedelta(minutes=random.randint(1, 15)) if late else now
            ev = {
                "order_id": current["order_id"],
                "restaurant_id": current["restaurant_id"],
                "customer_id": current["customer_id"],
                "city": current["city"],
                "status": status,
                "amount_mad": current["amount_mad"],
                "items_count": current["items_count"],
                "distance_km": current["distance_km"],
                "courier_id": current["courier_id"],
                "event_time": fmt(t),
            }
            producer.send("orders", key=ev["order_id"], value=ev)
            sent += 1
            if random.random() < 0.02:              # doublon (meme order_id et meme status)
                producer.send("orders", key=ev["order_id"], value=ev)
                sent += 1

            if time.time() - last_log >= 5:
                print("  %d evenements envoyes" % sent)
                last_log = time.time()
            time.sleep(1.0 / rate)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
    print("Termine : %d evenements envoyes" % sent)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=["file", "restaurants", "kafka"], required=True)
    p.add_argument("--n", type=int, default=50000)
    p.add_argument("--rate", type=int, default=20)
    p.add_argument("--max", type=int, default=0, dest="max_events")
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--out-dir", default="/home/jovyan/data")
    a = p.parse_args()
    if a.mode == "restaurants":
        make_restaurants(a.out_dir)
    elif a.mode == "file":
        make_history(a.out_dir, a.n)
    else:
        stream_kafka(a.rate, a.bootstrap, a.out_dir, a.max_events)

