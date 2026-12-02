"""Generateur de commandes FastFood.ma.

Chaque commande suit CREATED -> PICKED_UP -> DELIVERED, ou se termine par CANCELLED.
Le generateur simule environ 5 % d'evenements en retard (jusqu'a 15 minutes) et
environ 2 % de doublons (meme order_id et meme status).

Usage :
    python producer/producer.py --mode file --n 50000
    python producer/producer.py --mode kafka --rate 20
"""
import argparse
import heapq
import json
import math
import os
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

LATE_RATIO = 0.05
DUPLICATE_RATIO = 0.02
MAX_LATE_SECONDS = 15 * 60
SEEDED_HISTORY_END = datetime(2026, 11, 1, tzinfo=timezone.utc).timestamp()

# Mode kafka : origine et debit maximal servant a numeroter les commandes sans collision.
KAFKA_ID_EPOCH = datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()
KAFKA_MAX_RATE = 100
CANCEL_BEFORE_PICKUP = 0.05
CANCEL_AFTER_PICKUP = 0.03

# Ville -> (prefixe livreur, nombre de livreurs, premier client, dernier client)
# Les clients sont propres a une ville pour que le graphe de la Partie 6 ait du sens.
CITIES = {
    "Casablanca": ("CAS", 40, 1, 9000),
    "Rabat": ("RAB", 20, 9001, 13000),
    "Marrakech": ("MAR", 15, 13001, 17000),
    "Tanger": ("TAN", 15, 17001, 20000),
}

# Alternance travail/pause des livreurs. La pause depasse toujours 5 minutes pour
# que les fenetres de session de la Partie 5 se ferment reellement.
SHIFT_WORK_SECONDS = (5 * 60, 15 * 60)
SHIFT_BREAK_SECONDS = (6 * 60, 12 * 60)


class Couriers:
    """Livreurs d'une ville, chacun avec son cycle travail/pause."""

    def __init__(self, prefix, count, rng):
        self.shifts = []
        for number in range(1, count + 1):
            work = rng.uniform(*SHIFT_WORK_SECONDS)
            pause = rng.uniform(*SHIFT_BREAK_SECONDS)
            offset = rng.uniform(0, work + pause)
            self.shifts.append((f"L-{prefix}-{number:02d}", work, work + pause, offset))

    def pick(self, now, rng):
        on_shift = [
            courier for courier, work, cycle, offset in self.shifts
            if (now + offset) % cycle < work
        ]
        return rng.choice(on_shift or [shift[0] for shift in self.shifts])


class OrderSimulator:
    """Produit les evenements dans l'ordre ou ils deviennent dus sur l'horloge fournie."""

    def __init__(self, restaurants, rng, time_scale, first_order=1):
        self.rng = rng
        self.time_scale = time_scale
        self.restaurants = restaurants
        # Popularite tres inegale, comme sur une vraie plateforme (Partie 6).
        self.popularity = [1 / math.sqrt(rank + 1) for rank in range(len(restaurants))]
        rng.shuffle(self.popularity)
        self.couriers = {
            city: Couriers(prefix, count, rng)
            for city, (prefix, count, _, _) in CITIES.items()
        }
        self.pending = []
        self.sequence = 0
        self.next_order = first_order

    def _schedule(self, due, order, status):
        self.sequence += 1
        heapq.heappush(self.pending, (due, self.sequence, order, status))

    def _new_order(self):
        restaurant = self.rng.choices(self.restaurants, self.popularity)[0]
        city = restaurant["city"]
        _, _, first_customer, last_customer = CITIES[city]
        items = self.rng.randint(1, 6)
        order = {
            "order_id": f"ORD-{self.next_order:07d}",
            "restaurant_id": restaurant["restaurant_id"],
            "customer_id": f"C-{self.rng.randint(first_customer, last_customer):05d}",
            "city": city,
            "amount_mad": round(items * self.rng.lognormvariate(math.log(55), 0.35), 2),
            "items_count": items,
            "distance_km": round(min(0.3 + self.rng.expovariate(1 / 3.5), 15.0), 1),
            # Pas de livreur tant que la commande n'est pas recuperee.
            "courier_id": None,
        }
        self.next_order += 1
        return order

    def _emit(self, order, status, now):
        """Renvoie l'evenement et planifie l'etape suivante de la commande."""
        if status == "CREATED":
            if self.rng.random() < CANCEL_BEFORE_PICKUP:
                delay, following = self.rng.uniform(60, 300), "CANCELLED"
            else:
                delay, following = self.rng.uniform(300, 1200), "PICKED_UP"
            self._schedule(now + delay * self.time_scale, order, following)
        elif status == "PICKED_UP":
            order = {**order, "courier_id": self.couriers[order["city"]].pick(now, self.rng)}
            if self.rng.random() < CANCEL_AFTER_PICKUP:
                self._schedule(now + self.rng.uniform(60, 300) * self.time_scale, order, "CANCELLED")
            else:
                travel = order["distance_km"] * self.rng.uniform(120, 300)
                self._schedule(now + (120 + travel) * self.time_scale, order, "DELIVERED")

        return {**order, "status": status}

    def next_event(self, now):
        """Renvoie l'etape la plus ancienne si elle est due, sinon une nouvelle commande."""
        if self.pending and self.pending[0][0] <= now:
            _, _, order, status = heapq.heappop(self.pending)
        else:
            order, status = self._new_order(), "CREATED"
        return self._emit(order, status, now)


def timestamp(epoch_seconds):
    moment = datetime.fromtimestamp(epoch_seconds, tz=timezone.utc)
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def to_records(event, now, rng):
    """Applique les retards et doublons, puis renvoie une ou deux lignes JSON."""
    event_time = now
    if rng.random() < LATE_RATIO:
        # L'evenement est publie maintenant mais date d'avant : livreur hors reseau.
        event_time -= rng.uniform(60, MAX_LATE_SECONDS)
    record = {
        "order_id": event["order_id"],
        "restaurant_id": event["restaurant_id"],
        "customer_id": event["customer_id"],
        "city": event["city"],
        "status": event["status"],
        "amount_mad": event["amount_mad"],
        "items_count": event["items_count"],
        "distance_km": event["distance_km"],
        "courier_id": event["courier_id"],
        "event_time": timestamp(event_time),
    }
    line = json.dumps(record, ensure_ascii=False)
    return [line, line] if rng.random() < DUPLICATE_RATIO else [line]


def load_restaurants(path):
    with path.open(encoding="utf-8") as source:
        return [json.loads(line) for line in source if line.strip()]


def run_file(args, rng, restaurants):
    simulator = OrderSimulator(restaurants, rng, args.time_scale)
    # Avec une graine, la date de fin est fixe pour que le fichier soit identique a chaque fois.
    end = time.time() if args.seed is None else SEEDED_HISTORY_END
    start = end - timedelta(days=args.days).total_seconds()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    written = 0
    with args.output.open("w", encoding="utf-8", newline="\n") as out:
        while written < args.n:
            now = start + (end - start) * written / args.n
            for line in to_records(simulator.next_event(now), now, rng):
                if written < args.n:
                    out.write(line + "\n")
                    written += 1
    print(f"{written} evenements ecrits dans {args.output}")


def run_kafka(args, rng, restaurants):
    from kafka import KafkaProducer  # import ici : le mode file n'a pas besoin de Kafka

    producer = KafkaProducer(bootstrap_servers=args.bootstrap, acks="all")
    # Numerotation propre a ce lancement : un lancement ne cree pas plus de
    # KAFKA_MAX_RATE commandes par seconde, donc en partant de
    # (secondes depuis 2026) x KAFKA_MAX_RATE, chaque lancement commence au-dessus
    # des numeros des lancements precedents. Sans cela, ORD-0000001 reviendrait a
    # chaque lancement et designerait plusieurs commandes differentes.
    first_order = int((time.time() - KAFKA_ID_EPOCH) * KAFKA_MAX_RATE)
    simulator = OrderSimulator(restaurants, rng, args.time_scale, first_order)
    interval = 1 / args.rate
    sent = 0
    next_report = 500
    next_send = time.monotonic()
    print(f"Publication sur {args.topic} via {args.bootstrap} a {args.rate} evenements/s (Ctrl+C pour arreter)")
    try:
        while args.n is None or sent < args.n:
            now = time.time()
            event = simulator.next_event(now)
            for line in to_records(event, now, rng):
                # La cle order_id garde les etats d'une commande dans la meme partition.
                producer.send(args.topic, key=event["order_id"].encode(), value=line.encode())
                sent += 1
                next_send += interval
            pause = next_send - time.monotonic()
            if pause > 0:
                time.sleep(pause)
            if sent >= next_report:
                print(f"{sent} evenements envoyes", flush=True)
                next_report += 500
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
        print(f"Arret : {sent} evenements envoyes")


def positive(kind):
    def parse(text):
        value = kind(text)
        if value <= 0:
            raise argparse.ArgumentTypeError("la valeur doit etre strictement positive")
        return value
    return parse


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=["file", "kafka"], required=True)
    parser.add_argument("--n", type=positive(int), help="nombre d'evenements (obligatoire en mode file)")
    parser.add_argument("--rate", type=positive(float), default=20.0, help="evenements par seconde (mode kafka)")
    parser.add_argument("--output", type=Path, default=ROOT / "data" / "orders_history.jsonl")
    parser.add_argument("--restaurants", type=Path, default=ROOT / "data" / "restaurants.json")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094"))
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--days", type=positive(float), default=30.0, help="periode couverte par l'historique (mode file)")
    parser.add_argument("--time-scale", type=positive(float), help="multiplie la duree de vie des commandes (defaut : 1 en mode file, 0.1 en mode kafka)")
    parser.add_argument("--seed", type=int, help="graine pour un fichier identique a chaque generation (mode file)")
    args = parser.parse_args()

    if args.mode == "file" and args.n is None:
        parser.error("--n est obligatoire en mode file")
    if args.mode == "kafka" and args.rate > KAFKA_MAX_RATE:
        parser.error(f"--rate ne doit pas depasser {KAFKA_MAX_RATE} en mode kafka")
    if args.time_scale is None:
        # En direct, 0.1 fait apparaitre les DELIVERED en quelques minutes.
        args.time_scale = 1.0 if args.mode == "file" else 0.1

    rng = random.Random(args.seed)
    restaurants = load_restaurants(args.restaurants)
    if args.mode == "file":
        run_file(args, rng, restaurants)
    else:
        run_kafka(args, rng, restaurants)


if __name__ == "__main__":
    main()
