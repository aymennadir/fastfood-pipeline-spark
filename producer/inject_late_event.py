"""Publie des evenements de test volontairement en retard dans Kafka (Partie 4, watermark).

Chaque evenement a un order_id reconnaissable (ORD-LATE-15MIN, ORD-LATE-05MIN...) et un
event_time situe N minutes avant l'heure actuelle.

Usage :
    docker compose exec jupyter python3 producer/inject_late_event.py
    docker compose exec jupyter python3 producer/inject_late_event.py --minutes 15 5
"""
import argparse
import json
import os
import time
from datetime import datetime, timezone

from kafka import KafkaProducer


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--minutes", type=int, nargs="+", default=[15, 5], help="retards a simuler, en minutes")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094"))
    parser.add_argument("--topic", default="orders")
    args = parser.parse_args()

    producer = KafkaProducer(bootstrap_servers=args.bootstrap, acks="all")
    now = time.time()
    for minutes in args.minutes:
        event_time = datetime.fromtimestamp(now - minutes * 60, tz=timezone.utc)
        event = {
            "order_id": f"ORD-LATE-{minutes:02d}MIN",
            "restaurant_id": "R-056",
            "customer_id": "C-00001",
            "city": "Casablanca",
            # CREATED : ces evenements de test ne comptent pas dans le chiffre d'affaires.
            "status": "CREATED",
            "amount_mad": 100.0,
            "items_count": 1,
            "distance_km": 1.0,
            "courier_id": None,
            "event_time": event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        producer.send(args.topic, key=event["order_id"].encode(), value=json.dumps(event).encode())
        print(f"Envoye {event['order_id']} : event_time={event['event_time']} ({minutes} min de retard)")
    producer.flush()
    producer.close()
    print(f"Heure d'envoi : {datetime.fromtimestamp(now, tz=timezone.utc):%Y-%m-%dT%H:%M:%SZ}")


if __name__ == "__main__":
    main()
