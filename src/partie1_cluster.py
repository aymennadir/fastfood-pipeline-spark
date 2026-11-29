"""Partie 1 : connexion au cluster et informations demandees par le sujet.

Usage : docker compose exec jupyter python3 src/partie1_cluster.py
"""
import time

from pyspark.sql import SparkSession

EXPECTED_WORKERS = 2
TIMEOUT_SECONDS = 60


def wait_for_executors(sc):
    """Attend les executors : avant leur inscription, defaultParallelism vaut seulement 2."""
    deadline = time.time() + TIMEOUT_SECONDS
    while time.time() < deadline:
        # getExecutorMemoryStatus compte aussi le driver.
        executors = sc._jsc.sc().getExecutorMemoryStatus().size() - 1
        if executors >= EXPECTED_WORKERS:
            return executors
        time.sleep(1)
    raise TimeoutError(
        f"Moins de {EXPECTED_WORKERS} executors apres {TIMEOUT_SECONDS} s : "
        "verifier les Workers sur http://localhost:8080"
    )


def main():
    spark = (
        SparkSession.builder
        .appName("FastFood-Partie1")
        .master("spark://spark-master:7077")
        .getOrCreate()
    )
    sc = spark.sparkContext
    try:
        executors = wait_for_executors(sc)
        print(f"Version de Spark    : {spark.version}")
        print(f"Master              : {sc.master}")
        print(f"appName             : {sc.appName}")
        print(f"Executors           : {executors}")
        print(f"defaultParallelism  : {sc.defaultParallelism}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
