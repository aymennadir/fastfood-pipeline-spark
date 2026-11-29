# Pipeline temps réel FastFood.ma

Projet Écosystème Big Data 2 : Kafka → Spark Structured Streaming → MinIO (Bronze, Silver, Gold).

Aymen NADIR et Mohammed LEMINE, 5IASD G3, EMSI.

- Rapport du Jalon 1 (Parties 1 à 3) : `rapport/rapport_jalon1.pdf`
- Captures et preuves : dossier `captures/`

## Prérequis

- Docker Desktop démarré, avec au moins 8 Go de RAM alloués
- Les ports 4040, 4041, 7077, 8080-8082, 8888, 9000, 9001 et 9094 libres

## Versions

| Composant | Version | Remarque |
|---|---|---|
| Apache Spark | 3.5.3 | Scala 2.12, Python 3.8.10, image `apache/spark:3.5.3` |
| Apache Kafka | 3.8.0 | Mode KRaft |
| MinIO | `pgsty/minio` RELEASE.2026-08-04T00-00-00Z | Client `pgsty/mc` RELEASE.2026-10-26T00-00-00Z. Fork communautaire, car les images officielles `minio/*` ne sont plus accessibles |
| spark-sql-kafka | 3.5.3 | Avec kafka-clients 3.4.1 |
| hadoop-aws | 3.3.4 | Avec aws-java-sdk-bundle 1.12.262 |
| Delta Lake | 3.2.1 | delta-spark_2.12 |
| GraphFrames | 0.8.4-spark3.5-s_2.12 | |

Les jars sont intégrés à l'image (`docker/spark/Dockerfile`) : pas besoin de `--packages`.

## Lancement

```powershell
docker compose up -d --build
docker compose ps -a
```

Le premier build peut prendre plusieurs minutes (image finale d'environ 2,8 Go). `kafka-init` et `minio-init` doivent finir en `Exited (0)` : ils créent le topic `orders` et le bucket `lake`, puis s'arrêtent.

| Interface | Adresse | Identifiants |
|---|---|---|
| Spark Master | http://localhost:8080 | |
| Spark UI de l'application | http://localhost:4040 | Active tant que l'application tourne |
| Console MinIO (affichée sous le nom « Silo » par ce fork) | http://localhost:9001 | `minioadmin` / `minioadmin` |
| JupyterLab | http://localhost:8888 | |

Ces identifiants et l'accès Jupyter sans mot de passe sont réservés au développement local.

## Partie 1 : vérifier le cluster

```powershell
docker compose exec jupyter python3 src/partie1_cluster.py
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders
docker compose run --rm --entrypoint mc minio-init ls local
```

## Données

`data/restaurants.json` est déjà généré. Pour produire l'historique et le copier dans la couche Bronze :

```powershell
docker compose exec jupyter python3 producer/producer.py --mode file --n 50000 --seed 42
docker compose run --rm --entrypoint mc minio-init cp /data/orders_history.jsonl local/lake/bronze/history/
```

Pour publier le flux temps réel :

```powershell
docker compose exec jupyter python3 producer/producer.py --mode kafka --rate 20
```

Le mode `kafka` raccourcit par défaut la vie des commandes (`--time-scale 0.1`) pour que les `DELIVERED` apparaissent en quelques minutes. En mode `file`, `--seed` produit toujours le même fichier.

## Partie 2 : RDD

```powershell
docker compose exec jupyter python3 src/partie2_rdd.py
```

Ajouter `--keep-ui` pour garder la Spark UI ouverte (http://localhost:4040) et capturer le DAG.

## Partie 3 : Spark SQL et DataFrames

```powershell
docker compose exec jupyter python3 src/partie3_dataframes.py
```

Le script lit la couche Bronze et écrit `lake/silver/orders_history/`, partitionné par ville. Il accepte aussi `--keep-ui`.

Sur 50 000 événements, les écarts de temps sont noyés dans les coûts fixes. Pour mesurer sur 1 million d'événements (environ 233 Mo) :

```powershell
docker compose exec jupyter python3 producer/producer.py --mode file --n 1000000 --seed 7 --output data/orders_history_benchmark.jsonl
docker compose run --rm --entrypoint mc minio-init cp /data/orders_history_benchmark.jsonl local/lake/bronze/history_benchmark/
docker compose exec jupyter python3 src/partie3_dataframes.py --timing-only --history s3a://lake/bronze/history_benchmark/orders_history_benchmark.jsonl --runs 3
```

## Partie 4 : Structured Streaming depuis Kafka

Le producteur doit tourner dans un autre terminal :

```powershell
docker compose exec jupyter python3 producer/producer.py --mode kafka --rate 20
```

Puis une étape à la fois (`--duree` en secondes ; sans `--duree`, Ctrl+C pour arrêter) :

```powershell
# Flux décodé en console (append) et messages bruts dans lake/bronze/orders_raw/
docker compose exec jupyter python3 src/partie4_streaming.py brut --duree 60
# Nombre de commandes par ville et par statut (complete)
docker compose exec jupyter python3 src/partie4_streaming.py comptage --duree 60
# Fenêtres de 5 minutes avec un watermark de 10 minutes (update)
docker compose exec jupyter python3 src/partie4_streaming.py watermark --duree 240
```

Pendant l'étape `watermark`, `producer/inject_late_event.py` publie des événements de test en retard de 15 et 5 minutes. Les journaux obtenus sont dans `captures/partie4/`.

## Capture des couches du lac

```powershell
docker compose run --rm --entrypoint mc minio-init ls --recursive local/lake/
```

## Bon à savoir

- Le cluster a 4 cœurs : une application les prend tous. Arrêter un notebook (`spark.stop()`) avant d'en lancer un autre, sinon le second reste en attente.
- `docker compose down` garde les données ; `docker compose down -v` efface Kafka et MinIO.
