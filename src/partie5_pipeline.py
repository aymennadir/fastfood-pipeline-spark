"""Partie 5 : pipeline de production Spark-Kafka (Silver, Gold, fenetres, reprise).

Modes :
    pipeline      Quatre requetes en continu, chacune avec son checkpoint :
                    silver_orders_clean     Kafka -> dedoublonne et enrichi -> Parquet (city, date)
                  Les trois suivantes lisent la couche Silver comme un flux :
                    gold_kpi_city_10min     fenetre fixe de 10 min -> Delta Lake (MERGE)
                    annulations_glissantes  fenetre de 10 min glissant de 5 min -> console
                    sessions_livreurs       fenetre de session (5 min d'inactivite) -> console

    Pourquoi lire Silver plutot que Kafka : Spark 3.5 n'accepte deux operateurs a etat
    enchaines (dedoublonnage puis agregation) qu'en mode append. En lisant Silver, deja
    dedoublonnee, chaque agregation est le seul operateur a etat de sa requete.
    gold          Relit la table Gold en batch et affiche DESCRIBE HISTORY.
    verification  Compare les messages Kafka traites et la couche Silver : pertes, doublons.

Usage :
    docker compose exec jupyter python3 src/partie5_pipeline.py pipeline --duree 600
    docker compose exec jupyter python3 src/partie5_pipeline.py gold
    docker compose exec jupyter python3 src/partie5_pipeline.py verification
"""
import argparse
import json
import time

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import DateType, StringType, StructField, StructType, TimestampType

# Memes contrats qu'aux Parties 3 et 4.
from partie3_dataframes import ORDER_SCHEMA, distance_band, read_restaurants

KAFKA_BOOTSTRAP = "kafka:9092"
TOPIC = "orders"
SILVER_PATH = "s3a://lake/silver/orders_clean"
GOLD_PATH = "s3a://lake/gold/kpi_city_10min"
CHECKPOINTS = "s3a://lake/checkpoints"
WATERMARK = "10 minutes"
TRIGGER = "20 seconds"

# Schema de la couche Silver. city et date sont les dossiers de partition
# (city=.../date=...) : ils doivent venir EN DERNIER, car Spark ajoute toujours les
# colonnes de partition apres celles du fichier. Places ailleurs, les colonnes seraient
# lues au mauvais endroit.
SILVER_SCHEMA = StructType(
    [field for field in ORDER_SCHEMA.fields if field.name != "city"]
    + [
        StructField("kafka_timestamp", TimestampType()),
        StructField("restaurant_name", StringType()),
        StructField("category", StringType()),
        StructField("distance_band", StringType()),
        StructField("city", StringType()),
        StructField("date", DateType()),
    ]
)


# --------------------------------------------------------------------------- Flux nettoye

def clean_orders(spark, starting_offsets):
    """Kafka -> colonnes typees -> sans doublons -> enrichies avec le restaurant."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", starting_offsets)
        .load()
    )
    orders = (
        raw.select(
            F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("order"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .select("order.*", "kafka_timestamp")
        .dropna(subset=["order_id", "restaurant_id", "city", "status", "event_time"])
    )

    # Dedoublonnage sur (order_id, status), borne par le watermark. Avec
    # dropDuplicates(["order_id", "status"]) seul, Spark garderait chaque cle en
    # memoire pour toujours, car la cle ne contient pas de temps.
    # dropDuplicatesWithinWatermark (Spark 3.5) oublie une cle une fois le watermark
    # depasse : les doublons du generateur, identiques et immediats, sont tous retires.
    deduplicated = (
        orders.withWatermark("event_time", WATERMARK)
        .dropDuplicatesWithinWatermark(["order_id", "status"])
    )

    # Jointure flux-statique : le referentiel est lu une fois et diffuse aux executors.
    restaurants = read_restaurants(spark).select(
        "restaurant_id", F.col("name").alias("restaurant_name"), "category"
    )
    return (
        deduplicated.join(F.broadcast(restaurants), on="restaurant_id", how="left")
        .withColumn("distance_band", distance_band(F.col("distance_km")))
        .withColumn("date", F.to_date("event_time"))
    )


def silver_stream(spark):
    """La couche Silver lue comme un flux de fichiers.

    Comme Silver est ecrite par un sink fichier, Spark ne lit que les fichiers
    enregistres dans son journal _spark_metadata : jamais un fichier a moitie ecrit.
    """
    return spark.readStream.schema(SILVER_SCHEMA).parquet(SILVER_PATH).withWatermark("event_time", WATERMARK)


def ensure_folder(spark, path):
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).mkdirs(hadoop_path)


# --------------------------------------------------------------------------- Requetes

def start_silver(spark, args):
    return (
        clean_orders(spark, args.starting_offsets)
        .writeStream.queryName("silver_orders_clean")
        .format("parquet")
        .outputMode("append")
        .partitionBy("city", "date")
        .option("path", SILVER_PATH)
        .option("checkpointLocation", f"{CHECKPOINTS}/silver_orders_clean")
        .trigger(processingTime=TRIGGER)
        .start()
    )


def city_kpis(orders):
    """Fenetre fixe (tumbling) de 10 minutes par ville."""
    return (
        orders.groupBy(F.window("event_time", "10 minutes"), "city")
        .agg(
            F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("nb_commandes"),
            F.sum(F.when(F.col("status") == "DELIVERED", 1).otherwise(0)).alias("nb_livraisons"),
            F.round(F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad")).otherwise(0.0)), 2).alias("ca_mad"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "city", "nb_commandes", "nb_livraisons", "ca_mad",
        )
    )


def ensure_gold_table(spark):
    (
        DeltaTable.createIfNotExists(spark)
        .location(GOLD_PATH)
        .addColumn("window_start", "TIMESTAMP")
        .addColumn("window_end", "TIMESTAMP")
        .addColumn("city", "STRING")
        .addColumn("nb_commandes", "BIGINT")
        .addColumn("nb_livraisons", "BIGINT")
        .addColumn("ca_mad", "DOUBLE")
        .addColumn("updated_at", "TIMESTAMP")
        .execute()
    )


def merge_into_gold(batch, batch_id):
    """MERGE idempotent : rejouer un micro-batch reecrit les memes valeurs.

    En mode update, chaque ligne recue porte les totaux complets de sa fenetre :
    on remplace la ligne (window_start, city) au lieu d'additionner.
    """
    spark = batch.sparkSession
    updates = batch.withColumn("updated_at", F.current_timestamp())
    (
        DeltaTable.forPath(spark, GOLD_PATH).alias("gold")
        .merge(updates.alias("maj"), "gold.window_start = maj.window_start AND gold.city = maj.city")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def start_gold(spark, args):
    ensure_gold_table(spark)
    return (
        city_kpis(silver_stream(spark))
        .writeStream.queryName("gold_kpi_city_10min")
        .outputMode("update")
        .foreachBatch(merge_into_gold)
        .option("checkpointLocation", f"{CHECKPOINTS}/gold_kpi_city_10min")
        .trigger(processingTime=TRIGGER)
        .start()
    )


def start_cancellations(spark, args):
    """Fenetre de 10 minutes glissant toutes les 5 minutes.

    Taux d'annulation = annulations / commandes terminees (annulees + livrees)
    dans la fenetre : une commande creee dans une fenetre peut se terminer dans la suivante.
    """
    rates = (
        silver_stream(spark)
        .groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
        .agg(
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("annulees"),
            F.sum(F.when(F.col("status") == "DELIVERED", 1).otherwise(0)).alias("livrees"),
        )
        .withColumn(
            "taux_annulation_pct",
            F.round(100 * F.col("annulees") / F.greatest(F.col("annulees") + F.col("livrees"), F.lit(1)), 1),
        )
        .select(
            F.date_format("window.start", "HH:mm").alias("debut"),
            F.date_format("window.end", "HH:mm").alias("fin"),
            "city", "annulees", "livrees", "taux_annulation_pct",
        )
    )
    return (
        rates.writeStream.queryName("annulations_glissantes")
        .format("console")
        .outputMode("update")
        .option("truncate", "false")
        .option("numRows", 40)
        .option("checkpointLocation", f"{CHECKPOINTS}/annulations_glissantes")
        .trigger(processingTime=TRIGGER)
        .start()
    )


def start_sessions(spark, args):
    """Session de travail d'un livreur : se ferme apres 5 minutes sans evenement.

    Les fenetres de session ne supportent pas le mode update : en append, une
    session n'est ecrite qu'une fois fermee et depassee par le watermark.
    """
    sessions = (
        silver_stream(spark)
        .filter(F.col("courier_id").isNotNull())
        .groupBy(F.session_window("event_time", "5 minutes"), "courier_id", "city")
        .agg(
            F.min("event_time").alias("premier_evenement"),
            F.max("event_time").alias("dernier_evenement"),
            F.count("*").alias("evenements"),
        )
        .withColumn(
            "duree_travail_min",
            F.round((F.col("dernier_evenement").cast("long") - F.col("premier_evenement").cast("long")) / 60, 1),
        )
        .select(
            "courier_id", "city",
            F.date_format("premier_evenement", "HH:mm:ss").alias("debut"),
            F.date_format("dernier_evenement", "HH:mm:ss").alias("fin"),
            "evenements", "duree_travail_min",
        )
    )
    return (
        sessions.writeStream.queryName("sessions_livreurs")
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 40)
        .option("checkpointLocation", f"{CHECKPOINTS}/sessions_livreurs")
        .trigger(processingTime=TRIGGER)
        .start()
    )


class ProgressLog(StreamingQueryListener):
    def onQueryStarted(self, event):
        print(f"[demarrage] {event.name}", flush=True)

    def onQueryProgress(self, event):
        progress = event.progress
        source = progress.sources[0] if progress.sources else None
        line = (
            f"[progres] {progress.timestamp[11:19]} {progress.name} batch={progress.batchId} lignes={progress.numInputRows}"
            f" watermark={(progress.eventTime or {}).get('watermark', '-')}"
        )
        if progress.stateOperators:
            dropped = sum(op.numRowsDroppedByWatermark for op in progress.stateOperators)
            state = sum(op.numRowsTotal for op in progress.stateOperators)
            line += f" rejetees_par_watermark={dropped} lignes_en_etat={state}"
        if source is not None:
            line += f" offsets_fin={source.endOffset}"
        print(line, flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[arret] {event.id}", flush=True)


def run_pipeline(spark, args):
    spark.streams.addListener(ProgressLog())
    ensure_folder(spark, SILVER_PATH)  # les lecteurs de Silver demarrent avant son premier fichier
    queries = [
        start_silver(spark, args),
        start_gold(spark, args),
        start_cancellations(spark, args),
        start_sessions(spark, args),
    ]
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
        print("[pipeline] requetes arretees", flush=True)


# --------------------------------------------------------------------------- Gold en batch

def run_gold(spark, args):
    gold = spark.read.format("delta").load(GOLD_PATH)
    print(f"\n=== Table Gold : {gold.count()} lignes (fenetre de 10 minutes x ville) ===")
    (
        gold.orderBy(F.desc("window_start"), "city")
        .select(
            F.date_format("window_start", "yyyy-MM-dd HH:mm").alias("debut"),
            F.date_format("window_end", "HH:mm").alias("fin"),
            "city", "nb_commandes", "nb_livraisons", "ca_mad",
        )
        .show(24, truncate=False)
    )
    print("=== DESCRIBE HISTORY ===")
    history = spark.sql(f"DESCRIBE HISTORY delta.`{GOLD_PATH}`")
    print(f"Versions : {history.count()}")
    (
        history.select(
            "version", F.date_format("timestamp", "HH:mm:ss").alias("heure"), "operation",
            F.col("operationMetrics.numTargetRowsInserted").alias("inserees"),
            F.col("operationMetrics.numTargetRowsUpdated").alias("mises_a_jour"),
        )
        .orderBy(F.desc("version"))
        .show(12, truncate=False)
    )


# --------------------------------------------------------------------------- Verification

def read_checkpoint_offsets(spark, path):
    """Dernier objet JSON d'un fichier de checkpoint (offsets par partition)."""
    lines = [row.value for row in spark.read.text(path).collect()]
    return json.loads(next(line for line in reversed(lines) if line.strip().startswith("{") and TOPIC in line))


def last_batch_id(spark, folder):
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(folder)
    fs = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    ids = [int(status.getPath().getName()) for status in fs.listStatus(hadoop_path) if status.getPath().getName().isdigit()]
    return max(ids)


def run_verification(spark, args):
    checkpoint = f"{CHECKPOINTS}/silver_orders_clean"
    start = read_checkpoint_offsets(spark, f"{checkpoint}/sources/0/0")
    committed = last_batch_id(spark, f"{checkpoint}/commits")
    end = read_checkpoint_offsets(spark, f"{checkpoint}/offsets/{committed}")
    print(f"Offsets de depart (sources/0/0)        : {start}")
    print(f"Offsets du dernier batch valide ({committed:>3}) : {end}")

    kafka = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", json.dumps(start))
        .option("endingOffsets", json.dumps(end))
        .load()
        .select(F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"), F.col("timestamp").alias("kafka_timestamp"))
        .select("o.order_id", "o.status", "o.event_time", "kafka_timestamp")
    )
    # Un doublon est le MEME evenement publie deux fois : meme commande, meme statut,
    # meme event_time. Deux evenements eloignes qui partagent (order_id, status) sont
    # des evenements distincts, et Silver doit les garder tous les deux.
    event_key = ["order_id", "status", "event_time"]
    messages = kafka.count()
    expected = kafka.dropDuplicates(event_key)
    silver = spark.read.parquet(SILVER_PATH).select(*event_key)
    silver_rows, silver_unique = silver.count(), silver.dropDuplicates().count()

    missing = expected.join(silver.dropDuplicates(), event_key, "left_anti")
    extra = silver.dropDuplicates().join(expected.select(*event_key), event_key, "left_anti")
    missing = missing.withColumn(
        "retard_min", F.round((F.col("kafka_timestamp").cast("long") - F.col("event_time").cast("long")) / 60, 1)
    )
    nb_missing = missing.count()

    print(f"\nMessages Kafka dans la plage traitee    : {messages}")
    print(f"Evenements uniques attendus             : {expected.count()}")
    print(f"Lignes dans Silver                      : {silver_rows}")
    print(f"Doublons dans Silver                    : {silver_rows - silver_unique}")
    print(f"Lignes Silver absentes de Kafka         : {extra.count()}")
    print(f"Evenements attendus absents de Silver   : {nb_missing}")
    if nb_missing:
        print("Retard (en minutes) des evenements absents, au moment de leur publication :")
        missing.select(
            F.min("retard_min").alias("min"), F.max("retard_min").alias("max"), F.count("*").alias("nombre")
        ).show()
        missing.orderBy("retard_min").show(5, truncate=False)


# --------------------------------------------------------------------------- Main

MODES = {"pipeline": run_pipeline, "gold": run_gold, "verification": run_verification}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("mode", choices=MODES)
    parser.add_argument("--duree", type=int, default=0, help="pipeline : secondes avant arret (0 : jusqu'a Ctrl+C)")
    parser.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"],
                        help="pipeline : point de depart au tout premier lancement (ensuite, le checkpoint decide)")
    args = parser.parse_args()
    if args.duree < 0:
        parser.error("--duree doit etre positive")

    spark = (
        SparkSession.builder.appName(f"FastFood-Partie5-{args.mode}")
        .config("spark.sql.shuffle.partitions", 4)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        MODES[args.mode](spark, args)
    finally:
        time.sleep(1)
        spark.stop()


if __name__ == "__main__":
    main()
