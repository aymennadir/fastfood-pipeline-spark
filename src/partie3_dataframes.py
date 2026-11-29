"""Partie 3 : Spark SQL et DataFrames sur l'historique des commandes.

Usage :
    docker compose exec jupyter python3 src/partie3_dataframes.py
    docker compose exec jupyter python3 src/partie3_dataframes.py --keep-ui
    docker compose exec jupyter python3 src/partie3_dataframes.py --timing-only --history s3a://lake/bronze/history_benchmark/orders_history_benchmark.jsonl --runs 3

--keep-ui garde l'application ouverte pour capturer le DAG sur http://localhost:4040.
--timing-only ne lance que les mesures de temps, par exemple sur un historique plus gros.
"""
import argparse
import json
import statistics
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

HISTORY_PATH = "s3a://lake/bronze/history/orders_history.jsonl"
RESTAURANTS_PATH = "file:///workspace/data/restaurants.json"
SILVER_PATH = "s3a://lake/silver/orders_history"
CITIES = ["Casablanca", "Rabat", "Marrakech", "Tanger"]

# Schemas explicites : Spark ne parcourt pas les fichiers pour deviner les types.
ORDER_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("restaurant_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("city", StringType()),
    StructField("status", StringType()),
    StructField("amount_mad", DoubleType()),
    StructField("items_count", IntegerType()),
    StructField("distance_km", DoubleType()),
    StructField("courier_id", StringType()),
    StructField("event_time", TimestampType()),
])

RESTAURANT_SCHEMA = StructType([
    StructField("restaurant_id", StringType()),
    StructField("name", StringType()),
    StructField("city", StringType()),
    StructField("category", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
])

# Colonnes sans lesquelles une ligne est inutilisable (courier_id peut etre vide).
REQUIRED_COLUMNS = ["order_id", "restaurant_id", "city", "status", "amount_mad", "event_time"]

REVENUE_SQL = """
    SELECT city, ROUND(SUM(amount_mad), 2) AS ca_mad
    FROM orders
    WHERE status = 'DELIVERED'
    GROUP BY city
    ORDER BY ca_mad DESC
"""


def read_orders(spark, path):
    return spark.read.schema(ORDER_SCHEMA).json(path)


def read_restaurants(spark):
    return spark.read.schema(RESTAURANT_SCHEMA).json(RESTAURANTS_PATH)


def revenue_by_city(orders):
    """Meme calcul que la Partie 2, avec l'API DataFrame."""
    return (
        orders
        .filter(F.col("status") == "DELIVERED")
        .groupBy("city")
        .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"))
        .orderBy(F.desc("ca_mad"))
    )


def revenue_by_city_rdd(sc, path):
    """La version RDD de la Partie 2, refaite ici pour mesurer dans les memes conditions."""
    return (
        sc.textFile(path)
        .map(json.loads)
        .filter(lambda order: order["status"] == "DELIVERED")
        .map(lambda order: (order["city"], order["amount_mad"]))
        .reduceByKey(lambda a, b: a + b)
    )


def clean(orders):
    """Retire les lignes incompletes, puis les doublons (meme commande, meme statut)."""
    return orders.dropna(subset=REQUIRED_COLUMNS).dropDuplicates(["order_id", "status"])


def enrich(orders, restaurants):
    """Ajoute le nom et la categorie du restaurant a chaque evenement."""
    reference = restaurants.select(
        "restaurant_id",
        F.col("name").alias("restaurant_name"),
        "category",
        F.col("city").alias("restaurant_city"),
    )
    # Jointure externe gauche : un evenement sans restaurant connu est garde, pas perdu.
    return orders.join(reference, on="restaurant_id", how="left")


def revenue_by_category(enriched):
    """Le filtre est ecrit apres la jointure : Catalyst le deplacera avant."""
    return (
        enriched
        .filter(F.col("status") == "DELIVERED")
        .groupBy("city", "category")
        .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"), F.count("*").alias("livraisons"))
    )


def distance_band_python(distance_km):
    if distance_km is None:
        return None
    if distance_km < 2:
        return "court"
    if distance_km <= 5:
        return "moyen"
    return "long"


distance_band_udf = F.udf(distance_band_python, StringType())


def distance_band(column):
    """Version native. Le dernier when remplace otherwise : avec otherwise("long"),
    une distance manquante serait classee en long au lieu de rester vide."""
    return (
        F.when(column < 2, "court")
        .when(column <= 5, "moyen")
        .when(column > 5, "long")
    )


def band_counts(orders, band_column):
    # Un groupBy sur la colonne oblige Spark a la calculer. Un simple count()
    # la supprimerait du plan, et la mesure ne comparerait plus rien.
    return orders.withColumn("distance_band", band_column).groupBy("distance_band").count()


def compare(actions, runs):
    """Mesure plusieurs versions en les alternant a chaque tour.

    Alterner evite qu'une version profite d'un moment ou la machine est moins chargee.
    Une execution d'echauffement de chaque version n'est pas comptee.
    """
    for action in actions.values():
        action()
    timings = {label: [] for label in actions}
    for _ in range(runs):
        for label, action in actions.items():
            start = time.perf_counter()
            action()
            timings[label].append(time.perf_counter() - start)
    medians = {}
    for label, values in timings.items():
        medians[label] = statistics.median(values)
        print(f"{label:<20} mediane {medians[label]:.2f} s   (min {min(values):.2f}, max {max(values):.2f})")
    return medians


def run_timings(spark, sc, path, runs):
    """Chaque mesure relit le fichier : rien n'est garde en cache entre deux mesures."""
    print(f"Fichier : {path}")
    print(f"Evenements : {read_orders(spark, path).count():,}   Mesures par version : {runs}")

    print("\nCA par ville :")
    read_orders(spark, path).createOrReplaceTempView("orders")
    compare({
        "RDD (Partie 2)": lambda: revenue_by_city_rdd(sc, path).collect(),
        "DataFrame": lambda: revenue_by_city(read_orders(spark, path)).collect(),
        "SQL": lambda: spark.sql(REVENUE_SQL).collect(),
    }, runs)

    print("\ndistance_band :")
    medians = compare({
        "UDF Python": lambda: band_counts(read_orders(spark, path), distance_band_udf(F.col("distance_km"))).collect(),
        "when/otherwise": lambda: band_counts(read_orders(spark, path), distance_band(F.col("distance_km"))).collect(),
    }, runs)
    print(f"Rapport UDF / natif : {medians['UDF Python'] / medians['when/otherwise']:.1f}")


def as_dict(rows):
    return {row[0]: round(row[1], 2) for row in rows}


def same_values(left, right):
    return left.keys() == right.keys() and all(abs(left[key] - right[key]) < 0.01 for key in left)


def title(text):
    print(f"\n=== {text} ===")


def run_analysis(spark, sc, path):
    orders = read_orders(spark, path)
    restaurants = read_restaurants(spark)

    title("1. Lecture avec schema explicite")
    orders.printSchema()
    print(f"Evenements : {orders.count():,}   Restaurants : {restaurants.count():,}")
    missing = orders.select([F.sum(F.col(name).isNull().cast("int")).alias(name) for name in ORDER_SCHEMA.names]).first()
    print("Valeurs manquantes par colonne :", {name: missing[name] for name in ORDER_SCHEMA.names if missing[name]})

    title("2. CA par ville : DataFrame, SQL et RDD")
    revenue_df = as_dict(revenue_by_city(orders).collect())
    orders.createOrReplaceTempView("orders")
    revenue_sql = as_dict(spark.sql(REVENUE_SQL).collect())
    revenue_rdd = as_dict(revenue_by_city_rdd(sc, path).collect())
    for city in sorted(revenue_df, key=revenue_df.get, reverse=True):
        print(f"{city:<12}{revenue_df[city]:>16,.2f}")
    print(f"DataFrame = SQL : {same_values(revenue_df, revenue_sql)}   DataFrame = RDD : {same_values(revenue_df, revenue_rdd)}")

    title("3. Nettoyage et jointure avec les restaurants")
    cleaned = clean(orders)
    enriched = enrich(cleaned, restaurants)
    raw_count, clean_count = orders.count(), cleaned.count()
    print(f"Avant nettoyage : {raw_count:,}   apres : {clean_count:,}   doublons retires : {raw_count - clean_count:,}")
    print(f"Lignes apres jointure : {enriched.count():,}")
    print(f"Evenements sans restaurant connu : {enriched.filter(F.col('category').isNull()).count()}")
    print(f"Villes differentes entre commande et restaurant : {enriched.filter(F.col('city') != F.col('restaurant_city')).count()}")
    clean_total = cleaned.filter(F.col("status") == "DELIVERED").agg(F.sum("amount_mad")).first()[0]
    print(f"CA total apres nettoyage : {clean_total:,.2f}")

    print("\nCA par categorie et par ville (MAD, commandes livrees, sans doublons) :")
    category_revenue = revenue_by_category(enriched)
    table = {(row.city, row.category): row.ca_mad for row in category_revenue.collect()}
    categories = sorted({category for _, category in table})
    print(f"{'Categorie':<12}" + "".join(f"{city:>14}" for city in CITIES))
    for category in categories:
        # "-" : aucune livraison pour ce couple, ce qui n'est pas un CA de 0.
        cells = (f"{table[(city, category)]:>14,.2f}" if (city, category) in table else f"{'-':>14}" for city in CITIES)
        print(f"{category:<12}" + "".join(cells))

    title("4. distance_band : UDF Python et when/otherwise")
    distance = F.col("distance_km")
    differences = orders.filter(~distance_band_udf(distance).eqNullSafe(distance_band(distance))).count()
    print(f"Lignes ou les deux versions different : {differences}")
    for row in sorted(band_counts(orders, distance_band(distance)).collect(), key=lambda row: str(row[0])):
        print(f"{str(row['distance_band']):<8}{row['count']:>8,}")
    print("\nPlan physique avec l'UDF (noter BatchEvalPython) :")
    band_counts(orders, distance_band_udf(distance)).explain()
    print("Plan physique avec when/otherwise :")
    band_counts(orders, distance_band(distance)).explain()

    title("5. Couche Silver en Parquet, partitionnee par ville")
    silver = (
        enriched
        .withColumn("distance_band", distance_band(F.col("distance_km")))
        .drop("restaurant_city")
    )
    silver.write.mode("overwrite").partitionBy("city").parquet(SILVER_PATH)
    written = spark.read.parquet(SILVER_PATH)
    print(f"Ecrit dans {SILVER_PATH}")
    for row in written.groupBy("city").count().orderBy("city").collect():
        print(f"city={row['city']:<12}{row['count']:>8,} lignes")

    title("6. explain(True) sur la jointure")
    category_revenue.explain(True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--history", default=HISTORY_PATH, help="historique a lire")
    parser.add_argument("--runs", type=int, default=10, help="nombre de mesures par version")
    parser.add_argument("--timing-only", action="store_true", help="ne lancer que les mesures de temps")
    parser.add_argument("--keep-ui", action="store_true", help="attendre Entree avant de fermer l'application")
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs doit valoir au moins 1")

    spark = SparkSession.builder.appName("FastFood-Partie3-DataFrames").getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("ERROR")
    try:
        if not args.timing_only:
            run_analysis(spark, sc, args.history)
        title("7. Temps d'execution")
        run_timings(spark, sc, args.history, args.runs)

        if args.keep_ui:
            try:
                input("\nSpark UI ouverte sur http://localhost:4040. Entree pour fermer...")
            except EOFError:  # pas de clavier (lancement automatise) : on ferme normalement
                pass
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
