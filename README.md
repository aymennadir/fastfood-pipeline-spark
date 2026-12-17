# Pipeline temps réel FastFood.ma

Projet **Écosystème Big Data 2** (EMSI, 5IASD G3) : Aymen NADIR et Mohammed LEMINE.

Les commandes de FastFood.ma, une plateforme fictive de livraison de repas à Casablanca, Rabat, Marrakech et Tanger, arrivent en continu dans Kafka. Spark les traite et range les résultats dans un lac de données MinIO, en trois couches : Bronze, Silver et Gold.

## Sommaire

1. [Avancement](#avancement)
2. [Contenu du dépôt](#contenu-du-dépôt)
3. [Architecture](#architecture)
4. [Prérequis et versions](#prérequis-et-versions)
5. [Démarrage](#démarrage)
6. [Données](#données)
7. [Partie 1 : cluster](#partie-1--cluster)
8. [Partie 2 : RDD](#partie-2--rdd)
9. [Partie 3 : Spark SQL et DataFrames](#partie-3--spark-sql-et-dataframes)
10. [Partie 4 : Structured Streaming](#partie-4--structured-streaming)
11. [Partie 5 : pipeline de production](#partie-5--pipeline-de-production)
12. [Partie 6 : GraphFrames et GraphX](#partie-6--graphframes-et-graphx)
13. [Tests et vérifications](#tests-et-vérifications)
14. [Dépannage](#dépannage)
15. [Arrêter le projet](#arrêter-le-projet)

## Avancement

| Partie | Sujet | Script | État |
|---|---|---|---|
| 1 | Cluster et positionnement | `src/partie1_cluster.py` | Rendu (Jalon 1) |
| 2 | Batch avec les RDD | `src/partie2_rdd.py` | Rendu (Jalon 1) |
| 3 | Spark SQL et DataFrames | `src/partie3_dataframes.py` | Rendu (Jalon 1) |
| 4 | Structured Streaming depuis Kafka | `src/partie4_streaming.py` | Fonctionne |
| 5 | Pipeline de production Spark–Kafka | `src/partie5_pipeline.py` | Fonctionne |
| 6 | GraphFrames et GraphX | `src/partie6_graphframes.py`, `src/partie6_graphx.scala` | Fonctionne |

- Rapport du Jalon 1 : [`rapport/rapport_jalon1.pdf`](rapport/rapport_jalon1.pdf)
- Rapport du Jalon 2 (Parties 4 à 6) : [`rapport/rapport_jalon2.pdf`](rapport/rapport_jalon2.pdf)
- Présentation de la soutenance : [`rapport/presentation.pdf`](rapport/presentation.pdf)
- Captures et journaux d'exécution : [`captures/`](captures/)
- Échéances : Jalon 1 le 29/11/2026 ; rapport, présentation et livrables du Jalon 2 le 18/12/2026 ; soutenance la semaine suivante

## Contenu du dépôt

```text
.
├── docker-compose.yml          Kafka, Spark (1 Master, 2 Workers), MinIO, Jupyter
├── docker/spark/Dockerfile     Image Spark 3.5.3 avec Jupyter et les connecteurs
├── conf/spark-defaults.conf    Master, accès S3A à MinIO, Delta Lake
├── data/restaurants.json       Référentiel des 200 restaurants
├── producer/
│   ├── producer.py             Générateur de commandes (fichier ou Kafka)
│   ├── generate_restaurants.py Génère data/restaurants.json
│   └── inject_late_event.py    Publie des événements en retard (test du watermark)
├── src/
│   ├── partie1_cluster.py
│   ├── partie2_rdd.py
│   ├── partie3_dataframes.py
│   ├── partie4_streaming.py
│   ├── partie5_pipeline.py
│   ├── partie6_graphframes.py  Graphe en PySpark (GraphFrames) et figures
│   └── partie6_graphx.scala    Le même graphe en Scala (GraphX)
├── scripts/
│   └── preparer_soutenance.ps1 Démarre le cluster et vérifie qu'il est prêt pour une démonstration
├── captures/                   Captures d'écran et journaux, par partie
└── rapport/                    Rapports PDF et sources LaTeX
```

## Architecture

```mermaid
flowchart LR
    P[producer.py<br/>20 événements/s] --> K[(Kafka<br/>topic orders<br/>3 partitions)]
    K --> B[Bronze<br/>orders_raw<br/>JSON brut]
    K --> S[Silver<br/>orders_clean<br/>Parquet par ville et date]
    S --> G[Gold<br/>kpi_city_10min<br/>Delta Lake]
    S --> A[Taux d'annulation<br/>fenêtre glissante]
    S --> L[Sessions des livreurs<br/>fenêtre de session]
    R[restaurants.json] -. jointure .-> S
    H[Silver<br/>orders_history] --> GA[Gold<br/>graph_analysis<br/>GraphFrames et GraphX]
    R -. sommets restaurant .-> GA
```

Organisation du bucket `lake` dans MinIO :

| Dossier | Format | Contenu | Écrit par |
|---|---|---|---|
| `bronze/history/` | JSON | Historique de 50 000 événements | `producer.py --mode file`, puis `mc cp` |
| `bronze/orders_raw/` | JSON | Messages Kafka bruts, avec partition et offset | Partie 4, étape `brut` |
| `silver/orders_history/` | Parquet, par ville | Historique nettoyé et enrichi | Partie 3 |
| `silver/orders_clean/` | Parquet, par ville et date | Flux dédoublonné et enrichi | Partie 5 |
| `gold/kpi_city_10min/` | Delta Lake | Commandes, livraisons et CA par ville et par fenêtre de 10 minutes | Partie 5 |
| `gold/graph_analysis/` | Parquet | Sommets, arêtes, degrés, classements, motifs, concentrations, composantes, PageRank, temps | Partie 6 |
| `checkpoints/` | | Avancement de chaque requête de streaming | Parties 4 et 5 |

## Prérequis et versions

- Docker Desktop démarré, avec au moins 8 Go de RAM alloués
- Ports libres : 4040, 4041, 7077, 8080 à 8082, 8888, 9000, 9001, 9094

| Composant | Version | Remarque |
|---|---|---|
| Apache Spark | 3.5.3 | Scala 2.12, Python 3.8.10, image `apache/spark:3.5.3` |
| Apache Kafka | 3.8.0 | Mode KRaft, sans ZooKeeper |
| MinIO | `pgsty/minio` RELEASE.2026-08-04T00-00-00Z | Client `pgsty/mc` RELEASE.2026-10-26T00-00-00Z. Fork communautaire, car les images officielles `minio/*` ne sont plus accessibles |
| spark-sql-kafka | 3.5.3 | Avec kafka-clients 3.4.1 |
| hadoop-aws | 3.3.4 | Avec aws-java-sdk-bundle 1.12.262 |
| Delta Lake | 3.2.1 | delta-spark_2.12 |
| GraphFrames | 0.8.4-spark3.5-s_2.12 | Partie 6. Jar issu de `repos.spark-packages.org` ; son module Python, contenu dans le jar, est ajouté au `PYTHONPATH` |
| GraphX | Inclus dans Spark 3.5.3 | `spark-graphx_2.12`, utilisé depuis `spark-shell` (Scala) |
| networkx, matplotlib | 3.1, 3.7.5 | Figures de la Partie 6 |

Les jars sont intégrés à l'image (`docker/spark/Dockerfile`) : aucun `--packages` n'est nécessaire. Sans cette image, GraphFrames s'ajoute avec `--packages graphframes:graphframes:0.8.4-spark3.5-s_2.12 --repositories https://repos.spark-packages.org`.

## Démarrage

```powershell
docker compose up -d --build     # premier lancement : build de l'image (environ 2,8 Go)
docker compose ps -a             # kafka-init et minio-init doivent finir en Exited (0)
```

Après un redémarrage du PC, `docker compose start` suffit. Avant une démonstration, ce script démarre Docker et le cluster si besoin, puis vérifie les Workers, l'horloge de MinIO, le topic et les couches Gold :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\preparer_soutenance.ps1
```

| Interface | Adresse | Identifiants |
|---|---|---|
| Spark Master | http://localhost:8080 | |
| Spark UI de l'application en cours | http://localhost:4040 | |
| Console MinIO (affichée « Silo » par ce fork) | http://localhost:9001 | `minioadmin` / `minioadmin` |
| JupyterLab | http://localhost:8888 | |

Ces identifiants et l'accès sans mot de passe à Jupyter sont réservés au développement local.

> Dans les conteneurs, la commande est `python3` : `python` n'y existe pas.

## Données

Le référentiel `data/restaurants.json` est déjà dans le dépôt (`producer/generate_restaurants.py` le régénère).

```powershell
# Historique de 50 000 événements, toujours identique grâce à la graine
docker compose exec jupyter python3 producer/producer.py --mode file --n 50000 --seed 42
docker compose run --rm --entrypoint mc minio-init cp /data/orders_history.jsonl local/lake/bronze/history/

# Flux temps réel vers Kafka, à laisser tourner dans un terminal (Ctrl+C pour arrêter)
docker compose exec jupyter python3 producer/producer.py --mode kafka --rate 20
```

Le générateur injecte environ 5 % d'événements en retard (jusqu'à 15 minutes) et environ 2 % de doublons. En mode `kafka`, la vie des commandes est raccourcie (`--time-scale 0.1`) pour voir des livraisons en quelques minutes.

En mode `kafka`, chaque lancement numérote ses commandes à partir de (secondes depuis 2026) × 100, par exemple `ORD-2898230397`. Deux lancements successifs ne réutilisent donc jamais le même numéro, à condition que `--rate` ne dépasse pas 100. Le mode `file` garde `ORD-0000001`, pour rester reproductible.

## Partie 1 : cluster

```powershell
docker compose exec jupyter python3 src/partie1_cluster.py
```

Résultat attendu : Spark 3.5.3, 2 executors, `defaultParallelism` = 4.

## Partie 2 : RDD

```powershell
docker compose exec jupyter python3 src/partie2_rdd.py
docker compose exec jupyter python3 src/partie2_rdd.py --keep-ui    # garde la Spark UI ouverte pour capturer le DAG
```

Calcule le CA et le panier moyen par ville, le top 5 des restaurants, le lineage et les temps d'exécution.

## Partie 3 : Spark SQL et DataFrames

```powershell
docker compose exec jupyter python3 src/partie3_dataframes.py
docker compose exec jupyter python3 src/partie3_dataframes.py --keep-ui
```

Schéma explicite, CA en DataFrame et en SQL, jointure avec les restaurants, UDF et `when`, couche `silver/orders_history/`, `explain(True)` et mesure des temps.

Pour mesurer sur 1 million d'événements (environ 233 Mo) :

```powershell
docker compose exec jupyter python3 producer/producer.py --mode file --n 1000000 --seed 7 --output data/orders_history_benchmark.jsonl
docker compose run --rm --entrypoint mc minio-init cp /data/orders_history_benchmark.jsonl local/lake/bronze/history_benchmark/
docker compose exec jupyter python3 src/partie3_dataframes.py --timing-only --history s3a://lake/bronze/history_benchmark/orders_history_benchmark.jsonl --runs 3
```

## Partie 4 : Structured Streaming

Le producteur doit tourner dans un autre terminal (voir [Données](#données)). Une étape à la fois ; `--duree` est en secondes, et sans `--duree` on arrête avec Ctrl+C.

```powershell
# Flux décodé en console (append) et messages bruts dans bronze/orders_raw/
docker compose exec jupyter python3 src/partie4_streaming.py brut --duree 60

# Nombre de commandes par ville et par statut (complete)
docker compose exec jupyter python3 src/partie4_streaming.py comptage --duree 60

# Fenêtres de 5 minutes avec un watermark de 10 minutes (update)
docker compose exec jupyter python3 src/partie4_streaming.py watermark --duree 240

# Pendant l'étape watermark, après une minute environ : événements en retard de 15 et 5 minutes
docker compose exec jupyter python3 producer/inject_late_event.py --minutes 15 5
```

Résultat attendu : l'événement `ORD-LATE-15MIN` est rejeté par le watermark, `ORD-LATE-05MIN` est compté. Les journaux de référence sont dans `captures/partie4/`.

## Partie 5 : pipeline de production

Le producteur doit tourner dans un autre terminal.

```powershell
# Les quatre requêtes en continu (ici pendant 10 minutes)
docker compose exec jupyter python3 src/partie5_pipeline.py pipeline --duree 600

# Relire la table Gold en batch et afficher DESCRIBE HISTORY
docker compose exec jupyter python3 src/partie5_pipeline.py gold

# Comparer les messages Kafka traités et la couche Silver : pertes et doublons
docker compose exec jupyter python3 src/partie5_pipeline.py verification
```

| Requête | Source | Traitement | Sortie |
|---|---|---|---|
| `silver_orders_clean` | Kafka | Watermark de 10 min, `dropDuplicatesWithinWatermark(["order_id", "status"])`, jointure avec les restaurants, `distance_band` | `silver/orders_clean/` (Parquet, par ville et date) |
| `gold_kpi_city_10min` | Silver | Fenêtre fixe de 10 min par ville : commandes, livraisons, CA | `gold/kpi_city_10min/` (Delta, `MERGE`) |
| `annulations_glissantes` | Silver | Fenêtre de 10 min glissant de 5 min : taux d'annulation | Console |
| `sessions_livreurs` | Silver | Fenêtre de session de 5 min par livreur : durée de travail | Console |

Les trois dernières requêtes lisent Silver plutôt que Kafka : Spark 3.5 n'accepte deux opérateurs à état enchaînés (dédoublonnage puis agrégation) qu'en mode `append`.

## Partie 6 : GraphFrames et GraphX

Pas besoin du producteur. Lancer GraphFrames d'abord : il construit et exporte le graphe que GraphX relit.

```powershell
# 1. Contrôles, sommets et arêtes, degrés, motifs, concentrations, exports et figures
docker compose exec jupyter python3 src/partie6_graphframes.py

# 2. Le même graphe en Scala : degrés, composantes connexes, PageRank, comparaison avec GraphFrames
docker compose exec jupyter spark-shell --name FastFood-Partie6-GraphX -i src/partie6_graphx.scala
```

| Élément | Contenu |
|---|---|
| Source | `silver/orders_history` (Partie 3), sans numéro de commande réutilisé. `--silver` permet d'en choisir une autre |
| Sommets | `customer:`, `order:`, `restaurant:`, `courier:` (préfixe par type) |
| Arêtes | `PLACED` (client → commande), `FROM_RESTAURANT` (commande → restaurant), `HANDLED_BY` (commande → livreur), avec ville, statut final et horodatage |
| Sorties | `gold/graph_analysis/` (Parquet), `captures/partie6/` (journaux et figures) |

Résultat attendu : 28 264 sommets, 49 057 arêtes, 4 composantes connexes (une par ville), et **0 degré différent** entre GraphFrames et GraphX, sur Tanger comme sur le graphe complet.

## Tests et vérifications

### Le cluster et les services

```powershell
docker compose ps -a                                          # tous Up, sauf kafka-init et minio-init en Exited (0)
curl.exe -s http://localhost:8080/json/                       # "aliveworkers": 2, "cores": 4
docker compose exec jupyter python3 src/partie1_cluster.py    # Spark 3.5.3, 2 executors, defaultParallelism = 4
docker compose logs --tail 50 spark-master                    # journal d'un service
```

### Kafka

```powershell
# Les 3 partitions du topic
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders

# Dernier offset de chaque partition : relancer la commande, les valeurs doivent augmenter si le producteur tourne
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic orders

# Lire 5 messages
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic orders --from-beginning --max-messages 5

# Consumer groups : Spark garde ses offsets dans son checkpoint, la liste peut donc être vide
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
```

### MinIO et les couches du lac

```powershell
docker compose run --rm --entrypoint mc minio-init ls --recursive local/lake/                  # tout le lac
docker compose run --rm --entrypoint mc minio-init ls --recursive local/lake/silver/orders_clean/
docker compose run --rm --entrypoint mc minio-init ls local/lake/gold/kpi_city_10min/_delta_log/
```

### Checkpoints d'une requête

```powershell
# Batches planifiés (offsets/) et batches validés (commits/)
docker compose run --rm --entrypoint mc minio-init ls local/lake/checkpoints/silver_orders_clean/offsets/
docker compose run --rm --entrypoint mc minio-init ls local/lake/checkpoints/silver_orders_clean/commits/

# Offsets Kafka de fin d'un batch (remplacer 14 par un numéro de la liste)
docker compose run --rm --entrypoint mc minio-init cat local/lake/checkpoints/silver_orders_clean/offsets/14
```

### Test de reprise après arrêt (Partie 5, étape 6)

1. Lancer le producteur dans un terminal.
2. Lancer le pipeline : `docker compose exec jupyter python3 src/partie5_pipeline.py pipeline --duree 300`.
3. À l'arrêt du pipeline, laisser le producteur tourner 2 minutes, puis noter le dernier fichier de `offsets/` et de `commits/` (voir ci-dessus).
4. Relancer le pipeline. Dans son journal, le premier batch `silver_orders_clean` doit reprendre exactement les offsets notés : `offsets_fin={...}`.
5. Lancer `src/partie5_pipeline.py verification` : `Doublons dans Silver` doit valoir 0. Les seuls événements absents doivent être ceux rejetés par le watermark, c'est-à-dire publiés avec plus de 10 minutes de retard.

### Graphe (Partie 6)

```powershell
# Les exports du graphe
docker compose run --rm --entrypoint mc minio-init ls local/lake/gold/graph_analysis/

# Comparaison des degrés : la fin du journal GraphX doit indiquer "degres differents : 0"
docker compose exec jupyter spark-shell --name FastFood-Partie6-GraphX -i src/partie6_graphx.scala
```

### Repartir de zéro pour la Partie 5

> Ces commandes effacent définitivement les sorties et l'avancement de la Partie 5.

```powershell
foreach ($p in 'checkpoints/silver_orders_clean','checkpoints/gold_kpi_city_10min','checkpoints/annulations_glissantes','checkpoints/sessions_livreurs','silver/orders_clean','gold/kpi_city_10min') {
  docker compose run --rm --entrypoint mc minio-init rm --recursive --force "local/lake/$p/"
}
```

## Dépannage

| Symptôme | Cause | Solution |
|---|---|---|
| `python: executable file not found` | L'image ne contient que `python3` | Utiliser `python3` |
| Une application Spark reste en attente | Le cluster n'a que 4 cœurs, et une application les prend tous | Arrêter l'autre application (`spark.stop()` dans Jupyter) |
| `403 Forbidden` de MinIO après une mise en veille du PC | L'horloge de Docker est en retard au réveil, et MinIO refuse les requêtes trop décalées | Relancer la requête. Si l'erreur persiste : `wsl --shutdown`, puis redémarrer Docker Desktop |
| Chemins `/opt/...` transformés en `D:/Git/opt/...` | Git Bash convertit les chemins | Lancer les commandes depuis PowerShell, ou définir `MSYS_NO_PATHCONV=1` |
| Executors arrêtés avec le code 52 | Manque de mémoire (`OutOfMemoryError`) dans un executor | Regarder `/opt/spark/work/<application>/<executor>/stderr` dans un Worker |

## Arrêter le projet

```powershell
docker compose stop      # arrête les conteneurs, garde tout
docker compose down      # supprime les conteneurs, garde les données (volumes)
docker compose down -v   # supprime aussi les données de Kafka et MinIO
```
