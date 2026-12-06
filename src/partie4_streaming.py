"""Partie 4 : Structured Streaming depuis Kafka.

Trois etapes, a lancer pendant que le producteur publie
(python3 producer/producer.py --mode kafka --rate 20) :

    brut       Flux decode affiche en console (append) et, en parallele,
               messages bruts ecrits en JSON dans lake/bronze/orders_raw/.
    comptage   Nombre de commandes par ville et par statut (complete).
    watermark  Comptage par fenetre de 5 minutes avec un watermark de 10 minutes
               sur event_time (update), et suivi des evenements rejetes.

Usage :
    docker compose exec jupyter python3 src/partie4_streaming.py brut --duree 60
    docker compose exec jupyter python3 src/partie4_streaming.py comptage --duree 60
    docker compose exec jupyter python3 src/partie4_streaming.py watermark --duree 300

--duree 0 (defaut) : tourne jusqu'a Ctrl+C.
"""
import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

# Le schema de la Partie 3 : le meme contrat de donnees en batch et en flux.
from partie3_dataframes import ORDER_SCHEMA

KAFKA_BOOTSTRAP = "kafka:9092"
TOPIC = "orders"
BRONZE_PATH = "s3a://lake/bronze/orders_raw"
CHECKPOINTS = "s3a://lake/checkpoints"
TRIGGER = "10 seconds"


def read_kafka(spark, starting_offsets):
    """Source Kafka : chaque message devient une ligne (key, value, topic, partition, offset, timestamp)."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", starting_offsets)
        .load()
    )


def decode(raw):
    """value (octets) -> texte JSON -> colonnes typees, avec le schema de la Partie 3."""
    return (
        raw.select(
            F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("order"),
            F.col("partition"),
            F.col("offset"),
        )
        .select("order.*", "partition", "offset")
    )


def run_brut(spark, args):
    raw = read_kafka(spark, args.starting_offsets)

    console = (
        decode(raw)
        .select("order_id", "city", "status", "amount_mad", "courier_id", "event_time", "partition", "offset")
        .writeStream.queryName("console_brut")
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 8)
        .trigger(processingTime=TRIGGER)
        .start()
    )

    # Bronze : le message tel que lu dans Kafka, sans interpretation. Un JSON mal forme
    # y reste visible (value) au lieu de disparaitre dans un from_json qui renverrait null.
    bronze = (
        raw.select(
            F.col("key").cast("string").alias("key"),
            F.col("value").cast("string").alias("value"),
            "topic",
            "partition",
            "offset",
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .writeStream.queryName("bronze_orders_raw")
        .format("json")
        .outputMode("append")
        .option("path", BRONZE_PATH)
        .option("checkpointLocation", f"{CHECKPOINTS}/bronze_orders_raw")
        .trigger(processingTime=TRIGGER)
        .start()
    )
    return [console, bronze]


def run_comptage(spark, args):
    counts = (
        decode(read_kafka(spark, args.starting_offsets))
        .groupBy("city", "status")
        .count()
        .orderBy("city", "status")
    )
    # complete : a chaque micro-batch, toute la table de resultats est reaffichee.
    query = (
        counts.writeStream.queryName("comptage_ville_statut")
        .format("console")
        .outputMode("complete")
        .option("truncate", "false")
        .option("numRows", 20)
        .trigger(processingTime=TRIGGER)
        .start()
    )
    return [query]


def run_watermark(spark, args):
    orders = decode(read_kafka(spark, args.starting_offsets))

    # En mode complete, Spark doit conserver toute la table et ignore le watermark.
    # Le watermark n'agit qu'en append ou update, sur une agregation par fenetre de temps.
    windowed = (
        orders.withWatermark("event_time", "10 minutes")
        .groupBy(F.window("event_time", "5 minutes"), "city")
        .count()
        .select(
            F.date_format("window.start", "HH:mm").alias("debut"),
            F.date_format("window.end", "HH:mm").alias("fin"),
            "city",
            "count",
        )
    )
    counts = (
        windowed.writeStream.queryName("fenetres_watermark")
        .format("console")
        .outputMode("update")
        .option("truncate", "false")
        .option("numRows", 30)
        .trigger(processingTime=TRIGGER)
        .start()
    )

    # Les evenements de test injectes (ORD-LATE-...) : on voit quand ils arrivent.
    injected = (
        orders.filter(F.col("order_id").startswith("ORD-LATE"))
        .select("order_id", "city", "status", "event_time", "partition", "offset")
        .writeStream.queryName("evenements_injectes")
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .trigger(processingTime=TRIGGER)
        .start()
    )
    return [counts, injected]


class ProgressLog(StreamingQueryListener):
    """Resume de chaque micro-batch : lignes lues, watermark, lignes rejetees car trop en retard."""

    def onQueryStarted(self, event):
        print(f"[demarrage] {event.name}", flush=True)

    def onQueryProgress(self, event):
        progress = event.progress
        line = f"[progres] {progress.timestamp[11:19]} {progress.name} batch={progress.batchId} lignes={progress.numInputRows}"
        event_time = progress.eventTime or {}
        if "watermark" in event_time:
            line += f" max_event_time={event_time.get('max', '-')} watermark={event_time['watermark']}"
        dropped = sum(op.numRowsDroppedByWatermark for op in progress.stateOperators)
        if progress.stateOperators:
            line += f" rejetees_par_watermark={dropped}"
        print(line, flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[arret] {event.id}", flush=True)


STEPS = {"brut": run_brut, "comptage": run_comptage, "watermark": run_watermark}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("etape", choices=STEPS)
    parser.add_argument("--duree", type=int, default=0, help="secondes avant arret (0 : jusqu'a Ctrl+C)")
    parser.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"],
                        help="ou commencer la lecture du topic au premier demarrage")
    args = parser.parse_args()
    if args.duree < 0:
        parser.error("--duree doit etre positive")

    spark = (
        SparkSession.builder.appName(f"FastFood-Partie4-{args.etape}")
        .config("spark.sql.shuffle.partitions", 4)  # 200 par defaut : trop pour 4 coeurs et un petit flux
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark.streams.addListener(ProgressLog())

    queries = STEPS[args.etape](spark, args)
    try:
        if args.duree:
            spark.streams.awaitAnyTermination(args.duree)
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        pass
    finally:
        for query in queries:
            query.stop()
        time.sleep(1)
        spark.stop()


if __name__ == "__main__":
    main()
