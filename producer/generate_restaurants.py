"""Genere data/restaurants.json : 200 restaurants fictifs, un objet JSON par ligne.

Usage : python producer/generate_restaurants.py
Le resultat est reproductible (graine fixe).
"""
import argparse
import json
import random
from pathlib import Path

# Ville -> (latitude, longitude, part des restaurants)
CITIES = {
    "Casablanca": (33.5731, -7.5898, 0.40),
    "Rabat": (34.0209, -6.8416, 0.22),
    "Marrakech": (31.6295, -7.9811, 0.20),
    "Tanger": (35.7595, -5.8340, 0.18),
}
CATEGORIES = ["pizza", "tacos", "sushi", "marocain", "burger", "poulet", "healthy", "patisserie"]
NAME_PREFIXES = ["Chez", "Le Coin", "La Maison", "Dar", "Express", "Le Petit", "Atlas", "Medina"]
NAME_SUFFIXES = {
    "pizza": "Pizza", "tacos": "Tacos", "sushi": "Sushi", "marocain": "Tajine",
    "burger": "Burger", "poulet": "Poulet", "healthy": "Salades", "patisserie": "Douceurs",
}


def generate(count, seed):
    rng = random.Random(seed)
    cities = list(CITIES)
    weights = [CITIES[city][2] for city in cities]
    rows = []
    for number in range(1, count + 1):
        city = rng.choices(cities, weights)[0]
        lat, lon, _ = CITIES[city]
        category = rng.choice(CATEGORIES)
        rows.append({
            "restaurant_id": f"R-{number:03d}",
            "name": f"{rng.choice(NAME_PREFIXES)} {NAME_SUFFIXES[category]} {number:03d}",
            "city": city,
            "category": category,
            "latitude": round(lat + rng.uniform(-0.06, 0.06), 6),
            "longitude": round(lon + rng.uniform(-0.06, 0.06), 6),
        })
    return rows


def main():
    root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=200)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path, default=root / "data" / "restaurants.json")
    args = parser.parse_args()

    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8", newline="\n") as out:
        for row in generate(args.count, args.seed):
            out.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(f"{args.count} restaurants ecrits dans {args.output}")


if __name__ == "__main__":
    main()
