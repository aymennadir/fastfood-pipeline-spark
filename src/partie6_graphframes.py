"""Partie 6 : graphe clients - commandes - restaurants - livreurs avec GraphFrames.

Etapes :
  1. Construire le jeu de donnees depuis la couche Silver et restaurants.json,
     avec controle des cles manquantes et du dedoublonnage.
  2. Sommets (id prefixe par type) et aretes PLACED, FROM_RESTAURANT, HANDLED_BY.
  3. GraphFrame : degres, degres entrants et sortants, classements.
  4. Motifs find() : client -> commande -> restaurant et commande -> livreur,
     repartition par ville et concentrations qui meritent une verification.
  5. Export Parquet dans lake/gold/graph_analysis/ et figures dans captures/partie6/.

Usage :
    docker compose exec jupyter python3 src/partie6_graphframes.py
    docker compose exec jupyter python3 src/partie6_graphframes.py --silver s3a://lake/silver/orders_clean

Par defaut, la source est silver/orders_history (Partie 3) : nettoyee, sans numero de
commande reutilise. silver/orders_clean (Partie 5) contient des numeros reutilises
entre deux lancements du producteur anterieurs au 02/12/2026.
"""
import argparse
import statistics
import time

import matplotlib

matplotlib.use("Agg")  # pas d'ecran dans le conteneur
import matplotlib.pyplot as plt  # noqa: E402
import networkx as nx  # noqa: E402
from graphframes import GraphFrame  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.window import Window  # noqa: E402

from partie3_dataframes import read_restaurants  # noqa: E402

SILVER_PATH = "s3a://lake/silver/orders_history"
GRAPH_PATH = "s3a://lake/gold/graph_analysis"
FIGURES = "/workspace/captures/partie6"
SUBSET_CITY = "Tanger"
CITIES = ["Casablanca", "Rabat", "Marrakech", "Tanger"]
TYPE_COLORS = {"customer": "#4C78A8", "order": "#B0B0B0", "restaurant": "#E45756", "courier": "#54A24B"}
TIMING_RUNS = 3


def title(text):
    print(f"\n=== {text} ===", flush=True)


# --------------------------------------------------------------------------- 1. Donnees

def status_rank(column):
    """Ordre du cycle de vie. On ne prend pas le dernier event_time : un evenement
    en retard porte un event_time anterieur et fausserait le statut final."""
    return (
        F.when(column == "DELIVERED", 4)
        .when(column == "CANCELLED", 3)
        .when(column == "PICKED_UP", 2)
        .otherwise(1)
    )


def build_orders(silver):
    """Une ligne par commande, a partir de ses evenements."""
    return (
        silver.groupBy("order_id")
        .agg(
            # countDistinct ignore les valeurs nulles : un livreur absent ne compte pas.
            F.countDistinct("customer_id").alias("nb_clients"),
            F.countDistinct("restaurant_id").alias("nb_restaurants"),
            F.countDistinct("courier_id").alias("nb_livreurs"),
            F.first("customer_id", ignorenulls=True).alias("customer_id"),
            F.first("restaurant_id", ignorenulls=True).alias("restaurant_id"),
            F.first("courier_id", ignorenulls=True).alias("courier_id"),
            F.first("city", ignorenulls=True).alias("city"),
            F.min("event_time").alias("created_at"),
            F.max(status_rank(F.col("status"))).alias("rang_statut"),
            F.count("*").alias("evenements"),
        )
        .withColumn(
            "final_status",
            F.when(F.col("rang_statut") == 4, "DELIVERED")
            .when(F.col("rang_statut") == 3, "CANCELLED")
            .when(F.col("rang_statut") == 2, "PICKED_UP")
            .otherwise("CREATED"),
        )
    )


def check_quality(silver, orders):
    title("1. Controle des donnees")
    events = silver.count()
    print(f"Evenements dans Silver : {events:,}")
    for column in ["order_id", "customer_id", "restaurant_id", "city", "status", "courier_id"]:
        missing = silver.filter(F.col(column).isNull()).count()
        print(f"  {column:<14} manquant : {missing:,}")
    duplicates = events - silver.dropDuplicates(["order_id", "status", "event_time"]).count()
    print(f"Doublons (meme commande, statut et event_time) : {duplicates}")

    print(f"Commandes : {orders.count():,}")
    conflicts = orders.filter("nb_clients > 1 OR nb_restaurants > 1 OR nb_livreurs > 1").count()
    print(f"Commandes avec plusieurs clients, restaurants ou livreurs : {conflicts}")
    print("Commandes sans livreur, par statut final (normal avant la recuperation) :")
    (
        orders.filter(F.col("courier_id").isNull())
        .groupBy("final_status").count().orderBy("final_status")
        .show(truncate=False)
    )
    return {"evenements": events, "doublons": duplicates, "conflits": conflicts}


# --------------------------------------------------------------------------- 2. Graphe

def build_vertices(orders, restaurants):
    def typed(prefix, column):
        return F.concat(F.lit(f"{prefix}:"), F.col(column))

    customers = orders.groupBy("customer_id").agg(F.first("city").alias("city")).select(
        typed("customer", "customer_id").alias("id"), F.lit("customer").alias("type"),
        F.col("customer_id").alias("label"), "city",
        F.lit(None).cast("string").alias("name"), F.lit(None).cast("string").alias("category"),
    )
    order_vertices = orders.select(
        typed("order", "order_id").alias("id"), F.lit("order").alias("type"),
        F.col("order_id").alias("label"), "city",
        F.lit(None).cast("string").alias("name"), F.lit(None).cast("string").alias("category"),
    )
    # Tous les restaurants du referentiel, y compris ceux sans commande.
    restaurant_vertices = restaurants.select(
        typed("restaurant", "restaurant_id").alias("id"), F.lit("restaurant").alias("type"),
        F.col("restaurant_id").alias("label"), "city", "name", "category",
    )
    couriers = (
        orders.filter(F.col("courier_id").isNotNull())
        .groupBy("courier_id").agg(F.first("city").alias("city"))
        .select(
            typed("courier", "courier_id").alias("id"), F.lit("courier").alias("type"),
            F.col("courier_id").alias("label"), "city",
            F.lit(None).cast("string").alias("name"), F.lit(None).cast("string").alias("category"),
        )
    )
    return customers.unionByName(order_vertices).unionByName(restaurant_vertices).unionByName(couriers)


def build_edges(orders):
    attributes = [F.col("city"), F.col("final_status").alias("status"), F.col("created_at").alias("timestamp")]
    order_id = F.concat(F.lit("order:"), F.col("order_id"))
    placed = orders.select(
        F.concat(F.lit("customer:"), F.col("customer_id")).alias("src"), order_id.alias("dst"),
        F.lit("PLACED").alias("relationship"), *attributes,
    )
    from_restaurant = orders.select(
        order_id.alias("src"), F.concat(F.lit("restaurant:"), F.col("restaurant_id")).alias("dst"),
        F.lit("FROM_RESTAURANT").alias("relationship"), *attributes,
    )
    handled_by = orders.filter(F.col("courier_id").isNotNull()).select(
        order_id.alias("src"), F.concat(F.lit("courier:"), F.col("courier_id")).alias("dst"),
        F.lit("HANDLED_BY").alias("relationship"), *attributes,
    )
    return placed.unionByName(from_restaurant).unionByName(handled_by)


def check_graph(vertices, edges):
    title("2. Sommets et aretes")
    vertices.groupBy("type").count().orderBy("type").show()
    edges.groupBy("relationship").count().orderBy("relationship").show()
    duplicate_ids = vertices.count() - vertices.select("id").distinct().count()
    duplicate_edges = edges.count() - edges.dropDuplicates(["src", "dst", "relationship"]).count()
    ids = vertices.select("id")
    orphans = (
        edges.select(F.col("src").alias("id")).union(edges.select(F.col("dst").alias("id")))
        .distinct().join(ids, "id", "left_anti").count()
    )
    unused = (
        vertices.filter("type = 'restaurant'")
        .join(edges.select(F.col("dst").alias("id")).distinct(), "id", "left_anti").count()
    )
    print(f"Identifiants de sommets en double : {duplicate_ids}")
    print(f"Aretes en double : {duplicate_edges}")
    print(f"Extremites d'arete sans sommet : {orphans}")
    print(f"Restaurants du referentiel sans aucune commande : {unused}")


# --------------------------------------------------------------------------- 3. Degres

def degree_table(graph):
    return (
        graph.degrees
        .join(graph.inDegrees, "id", "left")
        .join(graph.outDegrees, "id", "left")
        .fillna(0, ["inDegree", "outDegree"])
        .join(graph.vertices.select("id", "type", "label", "city", "name"), "id")
    )


def ranking(degrees, vertex_type):
    """Pour un restaurant ou un livreur, le degre entrant = nombre de commandes reliees."""
    return (
        degrees.filter(F.col("type") == vertex_type)
        .select("label", "name", "city", F.col("inDegree").alias("commandes"))
        .withColumn("rang", F.dense_rank().over(Window.orderBy(F.desc("commandes"))))
        .orderBy("rang", "label")
    )


# --------------------------------------------------------------------------- 4. Motifs

def order_paths(graph):
    """Motif client -> commande -> restaurant."""
    return (
        graph.find("(c)-[p]->(o); (o)-[f]->(r)")
        .filter("p.relationship = 'PLACED' AND f.relationship = 'FROM_RESTAURANT'")
        .select(
            F.col("c.label").alias("customer_id"), F.col("o.label").alias("order_id"),
            F.col("r.label").alias("restaurant_id"), F.col("r.name").alias("restaurant_name"),
            F.col("r.city").alias("city"), F.col("p.status").alias("status"),
        )
    )


def courier_assignments(graph):
    """Motif commande -> livreur."""
    return (
        graph.find("(o)-[h]->(l)")
        .filter("h.relationship = 'HANDLED_BY'")
        .select(
            F.col("o.label").alias("order_id"), F.col("l.label").alias("courier_id"),
            F.col("h.city").alias("city"), F.col("h.status").alias("status"),
        )
    )


def city_reading(graph, paths, assignments):
    complete = (
        graph.find("(c)-[p]->(o); (o)-[f]->(r); (o)-[h]->(l)")
        .filter("p.relationship = 'PLACED' AND f.relationship = 'FROM_RESTAURANT' AND h.relationship = 'HANDLED_BY'")
        .groupBy(F.col("r.city").alias("city")).agg(F.count("*").alias("parcours_complets"))
    )
    per_city = (
        paths.groupBy("city").agg(
            F.count("*").alias("commandes"),
            F.countDistinct("customer_id").alias("clients"),
            F.countDistinct("restaurant_id").alias("restaurants_actifs"),
            F.sum(F.when(F.col("status") == "DELIVERED", 1).otherwise(0)).alias("livrees"),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("annulees"),
        )
        .join(assignments.groupBy("city").agg(F.countDistinct("courier_id").alias("livreurs")), "city")
        .join(complete, "city")
        .withColumn("commandes_par_livreur", F.round(F.col("parcours_complets") / F.col("livreurs"), 1))
        .withColumn("commandes_par_client", F.round(F.col("commandes") / F.col("clients"), 2))
        .withColumn("taux_annulation_pct", F.round(100 * F.col("annulees") / F.col("commandes"), 2))
    )
    return per_city.orderBy(F.desc("commandes"))


def customer_restaurant_concentrations(paths):
    """Paires client-restaurant plus frequentes que le hasard ne l'explique.

    Attendu pour une paire : lambda = (commandes du client) x (part du restaurant dans
    les commandes de sa ville). Ecart en unites de Poisson : z = (k - lambda) / sqrt(lambda).
    Une paire est a verifier si k >= 3 et z >= 3. Ce n'est pas une preuve de fraude.
    """
    pairs = paths.groupBy("customer_id", "restaurant_id", "restaurant_name", "city").agg(F.count("*").alias("k"))
    customer_orders = paths.groupBy("customer_id").agg(F.count("*").alias("commandes_client"))
    city_orders = paths.groupBy("city").agg(F.count("*").alias("commandes_ville"))
    restaurant_share = (
        paths.groupBy("restaurant_id", "city").agg(F.count("*").alias("commandes_restaurant"))
        .join(city_orders, "city")
        .withColumn("part_restaurant", F.col("commandes_restaurant") / F.col("commandes_ville"))
    )
    return (
        pairs.join(customer_orders, "customer_id")
        .join(restaurant_share.select("restaurant_id", "part_restaurant"), "restaurant_id")
        .withColumn("attendu", F.col("commandes_client") * F.col("part_restaurant"))
        .withColumn("z", F.round((F.col("k") - F.col("attendu")) / F.sqrt("attendu"), 2))
        .withColumn("a_verifier", (F.col("k") >= 3) & (F.col("z") >= 3))
        .withColumn("attendu", F.round("attendu", 3))
    )


def courier_concentrations(assignments):
    """Livreurs avec plus d'annulations apres recuperation que le taux de leur ville.

    z = (k - n p) / sqrt(n p (1 - p)), approximation de la loi binomiale.
    """
    per_courier = assignments.groupBy("courier_id", "city").agg(
        F.count("*").alias("commandes"),
        F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("annulees"),
    )
    city_rate = per_courier.groupBy("city").agg((F.sum("annulees") / F.sum("commandes")).alias("taux_ville"))
    expected = F.col("commandes") * F.col("taux_ville")
    return (
        per_courier.join(city_rate, "city")
        .withColumn(
            "z",
            F.round((F.col("annulees") - expected) / F.sqrt(expected * (1 - F.col("taux_ville"))), 2),
        )
        .withColumn("a_verifier", F.col("z") >= 3)
        .withColumn("taux_ville", F.round(100 * F.col("taux_ville"), 2))
    )


# --------------------------------------------------------------------------- Mesures

def median_time(action):
    action()  # echauffement
    timings = []
    for _ in range(TIMING_RUNS):
        start = time.perf_counter()
        action()
        timings.append(time.perf_counter() - start)
    return statistics.median(timings)


# --------------------------------------------------------------------------- 5. Figures

def draw_courier_motif(vertices, edges, path):
    """Le livreur de Tanger qui a le plus de commandes, avec 10 de ses commandes."""
    handled = edges.filter((F.col("relationship") == "HANDLED_BY") & (F.col("city") == SUBSET_CITY))
    courier = handled.groupBy("dst").count().orderBy(F.desc("count"), "dst").first()["dst"]
    orders = [row["src"] for row in handled.filter(F.col("dst") == courier).orderBy("timestamp").limit(10).collect()]
    selected = edges.filter(
        F.col("src").isin(orders) | (F.col("dst").isin(orders) & (F.col("relationship") == "PLACED"))
    ).filter((F.col("relationship") != "HANDLED_BY") | (F.col("dst") == courier)).toPandas()
    types = {row["id"]: row["type"] for row in vertices.filter(
        F.col("id").isin(list(set(selected["src"]) | set(selected["dst"])))
    ).select("id", "type").collect()}

    graph = nx.DiGraph()
    for _, edge in selected.iterrows():
        graph.add_edge(edge["src"], edge["dst"], relationship=edge["relationship"])

    # Disposition en colonnes : clients -> commandes -> restaurants, livreur sous les commandes.
    order_nodes = sorted(node for node in graph if types.get(node) == "order")
    order_y = {node: -index for index, node in enumerate(order_nodes)}

    def mean_y(node):
        neighbours = [order_y[n] for n in list(graph.successors(node)) + list(graph.predecessors(node)) if n in order_y]
        return sum(neighbours) / len(neighbours)

    layout = {node: (1.6, y) for node, y in order_y.items()}
    for column, vertex_type in ((0.0, "customer"), (3.2, "restaurant")):
        nodes = sorted((n for n in graph if types.get(n) == vertex_type), key=mean_y, reverse=True)
        # Positions regulierement espacees dans l'ordre des commandes reliees : pas de chevauchement.
        span = len(order_nodes) - 1
        for index, node in enumerate(nodes):
            layout[node] = (column, -index * span / max(len(nodes) - 1, 1))
    layout[courier] = (1.6, -len(order_nodes) - 0.8)

    plt.figure(figsize=(11, 8.5))
    sizes = {"customer": 520, "order": 520, "restaurant": 900, "courier": 1100}
    for vertex_type, color in TYPE_COLORS.items():
        nodes = [node for node in graph if types.get(node) == vertex_type]
        nx.draw_networkx_nodes(graph, layout, nodelist=nodes, node_color=color,
                               node_size=sizes[vertex_type], label=vertex_type)
    straight = [(u, v) for u, v, d in graph.edges(data=True) if d["relationship"] != "HANDLED_BY"]
    handled = [(u, v) for u, v, d in graph.edges(data=True) if d["relationship"] == "HANDLED_BY"]
    nx.draw_networkx_edges(graph, layout, edgelist=straight, arrows=True, arrowsize=12,
                           edge_color="#777777", width=1.0, node_size=700)
    nx.draw_networkx_edges(graph, layout, edgelist=handled, arrows=True, arrowsize=12,
                           edge_color=TYPE_COLORS["courier"], width=1.0, node_size=900,
                           connectionstyle="arc3,rad=0.35")
    nx.draw_networkx_labels(graph, layout, labels={node: node.split(":", 1)[1] for node in graph}, font_size=7)
    for x, text in ((0.0, "Clients"), (1.6, "Commandes"), (3.2, "Restaurants")):
        plt.text(x, 1.2, text, ha="center", fontsize=11, fontweight="bold")
    plt.legend(scatterpoints=1, frameon=False, loc="lower left", markerscale=0.5,
               labels=["client (PLACED ->)", "commande", "restaurant (-> FROM_RESTAURANT)", "livreur (-> HANDLED_BY)"])
    plt.title(f"Motif autour du livreur {courier.split(':', 1)[1]} ({SUBSET_CITY}) : 10 commandes, "
              "leurs clients et leurs restaurants", pad=34)
    plt.axis("off")
    plt.tight_layout()
    plt.savefig(path, dpi=130)
    plt.close()
    return courier


def draw_city_reading(per_city, path):
    data = per_city.toPandas().set_index("city").loc[CITIES]
    figure, axes = plt.subplots(1, 3, figsize=(14, 4.2))
    data[["livrees", "annulees"]].plot.bar(stacked=True, ax=axes[0], color=["#54A24B", "#E45756"])
    axes[0].set_title("Commandes par ville et statut final")
    data["commandes_par_livreur"].plot.bar(ax=axes[1], color="#4C78A8")
    axes[1].set_title("Commandes traitees par livreur")
    data["taux_annulation_pct"].plot.bar(ax=axes[2], color="#E45756")
    axes[2].set_title("Taux d'annulation (%)")
    for axis in axes:
        axis.set_xlabel("")
        axis.tick_params(axis="x", rotation=0)
    plt.tight_layout()
    plt.savefig(path, dpi=130)
    plt.close()


# --------------------------------------------------------------------------- Main

def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--silver", default=SILVER_PATH, help="couche Silver a utiliser")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("FastFood-Partie6-GraphFrames")
        .config("spark.sql.shuffle.partitions", 8)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        silver = spark.read.parquet(args.silver)
        print(f"Source : {args.silver}")
        orders = build_orders(silver).cache()
        check_quality(silver, orders)

        vertices = build_vertices(orders, read_restaurants(spark))
        edges = build_edges(orders).dropDuplicates(["src", "dst", "relationship"])
        vertices.write.mode("overwrite").parquet(f"{GRAPH_PATH}/vertices")
        edges.write.mode("overwrite").parquet(f"{GRAPH_PATH}/edges")
        # Le graphe est construit a partir des fichiers exportes : GraphX lira les memes.
        vertices = spark.read.parquet(f"{GRAPH_PATH}/vertices").cache()
        edges = spark.read.parquet(f"{GRAPH_PATH}/edges").cache()
        check_graph(vertices, edges)
        graph = GraphFrame(vertices, edges)

        title("3. Degres")
        degrees = degree_table(graph).cache()
        (
            degrees.groupBy("type").agg(
                F.count("*").alias("sommets"), F.round(F.avg("degree"), 2).alias("degre_moyen"),
                F.max("degree").alias("degre_max"), F.round(F.avg("inDegree"), 2).alias("entrant_moyen"),
                F.round(F.avg("outDegree"), 2).alias("sortant_moyen"),
            ).orderBy("type").show()
        )
        restaurants_ranking = ranking(degrees, "restaurant")
        couriers_ranking = ranking(degrees, "courier")
        print("Restaurants associes au plus de commandes (degre entrant) :")
        restaurants_ranking.show(5, truncate=False)
        print("Livreurs associes au plus de commandes (degre entrant) :")
        couriers_ranking.select("label", "city", "commandes", "rang").show(5, truncate=False)
        degrees.write.mode("overwrite").parquet(f"{GRAPH_PATH}/graphframes_degres")
        restaurants_ranking.write.mode("overwrite").parquet(f"{GRAPH_PATH}/classement_restaurants")
        couriers_ranking.write.mode("overwrite").parquet(f"{GRAPH_PATH}/classement_livreurs")

        title("4. Motifs")
        paths = order_paths(graph).cache()
        assignments = courier_assignments(graph).cache()
        print(f"Motifs client -> commande -> restaurant : {paths.count():,}")
        print(f"Motifs commande -> livreur              : {assignments.count():,}")
        per_city = city_reading(graph, paths, assignments).cache()
        print("Lecture par ville :")
        per_city.show(truncate=False)
        per_city.write.mode("overwrite").parquet(f"{GRAPH_PATH}/motifs_par_ville")

        pairs = customer_restaurant_concentrations(paths).cache()
        print("Paires client-restaurant : nombre de commandes par paire")
        pairs.groupBy("k").count().orderBy("k").show()
        flagged_pairs = pairs.filter("a_verifier").orderBy(F.desc("z"))
        print(f"Paires a verifier (k >= 3 et z >= 3) : {flagged_pairs.count()}")
        flagged_pairs.select(
            "customer_id", "restaurant_id", "restaurant_name", "city", "k", "attendu", "z"
        ).show(10, truncate=False)
        flagged_pairs.write.mode("overwrite").parquet(f"{GRAPH_PATH}/concentrations_client_restaurant")

        couriers = courier_concentrations(assignments).cache()
        flagged_couriers = couriers.filter("a_verifier")
        print(f"Livreurs a verifier (annulations, z >= 3) : {flagged_couriers.count()}")
        couriers.orderBy(F.desc("z")).show(5, truncate=False)
        couriers.write.mode("overwrite").parquet(f"{GRAPH_PATH}/concentrations_livreurs")

        title(f"Sous-ensemble {SUBSET_CITY} (pour la comparaison avec GraphX)")
        subset_edges = edges.filter(F.col("city") == SUBSET_CITY)
        endpoints = subset_edges.select(F.col("src").alias("id")).union(subset_edges.select(F.col("dst").alias("id"))).distinct()
        subset = GraphFrame(vertices.join(endpoints, "id"), subset_edges)
        subset_degrees = subset.degrees
        subset_degrees.write.mode("overwrite").parquet(f"{GRAPH_PATH}/graphframes_degres_tanger")
        print(f"Sommets : {subset.vertices.count():,}  aretes : {subset_edges.count():,}")

        title(f"Temps GraphFrames (mediane de {TIMING_RUNS})")
        timings = [
            ("degres_graphe_complet", median_time(lambda: graph.degrees.collect())),
            (f"degres_{SUBSET_CITY.lower()}", median_time(lambda: subset.degrees.collect())),
            ("motif_client_commande_restaurant", median_time(lambda: order_paths(graph).count())),
        ]
        for label, seconds in timings:
            print(f"{label:<34} {seconds:.2f} s")
        spark.createDataFrame(timings, ["mesure", "secondes"]).write.mode("overwrite").parquet(
            f"{GRAPH_PATH}/temps_graphframes"
        )

        title("5. Figures")
        courier = draw_courier_motif(vertices, edges, f"{FIGURES}/p6_motif_livreur.png")
        draw_city_reading(per_city, f"{FIGURES}/p6_lecture_par_ville.png")
        print(f"Figures ecrites dans {FIGURES} (livreur represente : {courier})")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
