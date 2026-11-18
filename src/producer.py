import argparse
import json
import os
import random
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


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=["file", "restaurants", "kafka"], required=True)
    p.add_argument("--n", type=int, default=50000)
    p.add_argument("--rate", type=int, default=20)
    p.add_argument("--out-dir", default="/home/jovyan/data")
    a = p.parse_args()
    if a.mode == "restaurants":
        make_restaurants(a.out_dir)
    elif a.mode == "file":
        make_history(a.out_dir, a.n)
    else:
        raise SystemExit("Le mode kafka sera ajoute en Partie 4.")
