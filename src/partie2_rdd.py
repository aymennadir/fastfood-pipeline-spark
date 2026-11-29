"""Partie 2 : traitement batch de l'historique des commandes avec l'API RDD.

Usage :
    docker compose exec jupyter python3 src/partie2_rdd.py
    docker compose exec jupyter python3 src/partie2_rdd.py --keep-ui

--keep-ui garde l'application ouverte pour capturer le DAG sur http://localhost:4040.
"""
import argparse
import json
import statistics
import time

from pyspark.sql import SparkSession

HISTORY_PATH = "s3a://lake/bronze/history/orders_history.jsonl"
TIMING_RUNS = 5


def load_delivered(sc):
    """Transformations uniquement : rien n'est execute tant qu'aucune action n'est appelee."""
    orders = sc.textFile(HISTORY_PATH).map(json.loads)
    return orders.filter(lambda order: order["status"] == "DELIVERED")


def revenue_by_city(delivered):
    return (
        delivered
        .map(lambda order: (order["city"], order["amount_mad"]))
        .reduceByKey(lambda a, b: a + b)
    )


def average_basket_by_city(delivered):
    """Somme et nombre calcules en un seul passage, puis moyenne par ville."""
    return (
        delivered
        .map(lambda order: (order["city"], order["amount_mad"]))
        .aggregateByKey(
            (0.0, 0),
            lambda totals, amount: (totals[0] + amount, totals[1] + 1),
            lambda left, right: (left[0] + right[0], left[1] + right[1]),
        )
        .mapValues(lambda totals: (totals[0], totals[1], totals[0] / totals[1]))
    )


def delivered_by_restaurant(delivered):
    return (
        delivered
        .map(lambda order: (order["restaurant_id"], 1))
        .reduceByKey(lambda a, b: a + b)
    )


def run_action(sc, label, action):
    """Execute une action et renvoie son resultat, sa duree et ses jobs et stages Spark."""
    sc.setJobGroup(label, label)
    start = time.perf_counter()
    result = action()
    elapsed = time.perf_counter() - start
    time.sleep(0.5)  # l'interface de suivi est mise a jour de facon asynchrone
    tracker = sc.statusTracker()
    jobs = tracker.getJobIdsForGroup(label)
    stages = sum(len(tracker.getJobInfo(job).stageIds) for job in jobs)
    print(f"[{label}] {elapsed:.2f} s, {len(jobs)} job(s), {stages} stage(s)")
    return result, elapsed


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--keep-ui", action="store_true", help="attendre Entree avant de fermer l'application")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("FastFood-Partie2-RDD").getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")
    try:
        delivered = load_delivered(sc)

        print("\n=== Chiffre d'affaires et panier moyen par ville ===")
        revenue_rdd = revenue_by_city(delivered)
        revenue, _ = run_action(sc, "ca_par_ville", revenue_rdd.collect)
        baskets, _ = run_action(sc, "panier_moyen", average_basket_by_city(delivered).collect)
        print(f"{'Ville':<12}{'CA (reduceByKey)':>18}{'CA (aggregateByKey)':>21}{'Livraisons':>12}{'Panier moyen':>14}")
        revenue_lookup = dict(revenue)
        for city, (total, count, average) in sorted(baskets, key=lambda row: -row[1][0]):
            print(f"{city:<12}{revenue_lookup[city]:>18,.2f}{total:>21,.2f}{count:>12,}{average:>14,.2f}")

        print("\n=== Top 5 des restaurants par commandes livrees ===")
        top_five, _ = run_action(
            sc, "top5_restaurants",
            # A egalite, l'identifiant departage : le classement reste stable.
            lambda: delivered_by_restaurant(delivered).takeOrdered(5, key=lambda row: (-row[1], row[0])),
        )
        for rank, (restaurant, count) in enumerate(top_five, start=1):
            print(f"{rank}. {restaurant} : {count} commandes")

        print("\n=== Effet des doublons (non retires dans cette partie) ===")
        lines, _ = run_action(sc, "lignes_delivered", delivered.count)
        unique_orders = (
            delivered
            .map(lambda order: (order["order_id"], order["amount_mad"]))
            .reduceByKey(lambda first, _: first)
        )
        unique_count, _ = run_action(sc, "commandes_uniques", unique_orders.count)
        unique_revenue, _ = run_action(sc, "ca_sans_doublons", unique_orders.values().sum)
        gross_revenue = sum(revenue_lookup.values())
        print(f"Lignes DELIVERED : {lines:,}, commandes uniques : {unique_count:,}")
        print(f"CA avec doublons : {gross_revenue:,.2f}, sans doublons : {unique_revenue:,.2f}")
        print(f"Surestimation : {(gross_revenue / unique_revenue - 1) * 100:.2f} %")

        print("\n=== Lineage du chiffre d'affaires par ville ===")
        print(revenue_rdd.toDebugString().decode())

        print(f"\n=== Temps d'execution du CA par ville ({TIMING_RUNS} mesures) ===")
        # Le RDD est reconstruit a chaque mesure : reutiliser le meme ferait sauter le
        # stage de lecture, car Spark garde les fichiers du shuffle.
        timings = [
            run_action(sc, f"mesure_{run}", revenue_by_city(load_delivered(sc)).collect)[1]
            for run in range(1, TIMING_RUNS + 1)
        ]
        print(f"Mediane : {statistics.median(timings):.2f} s")

        if args.keep_ui:
            try:
                input("\nSpark UI ouverte sur http://localhost:4040. Entree pour fermer...")
            except EOFError:  # pas de clavier (lancement automatise) : on ferme normalement
                pass
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
