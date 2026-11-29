# Partie 1 : mise en place du cluster et positionnement

## Rôle des composants dans notre déploiement

Notre cluster Spark 3.5.3 tourne en mode standalone sous Docker Compose, avec un conteneur `spark-master`, deux conteneurs `spark-worker` (2 cœurs et 2 Go chacun) et un conteneur `jupyter`.

| Composant | Rôle général | Dans notre déploiement |
|---|---|---|
| **Driver** | Exécute le programme principal, construit le DAG, le découpe en stages et en tâches, puis planifie ces tâches. | Le processus Python lancé dans `jupyter` (mode client), avec la JVM associée. |
| **Executors** | Exécutent les tâches, gardent les données en cache et renvoient les résultats au Driver. | Une JVM démarrée sur chacun des deux Workers pour notre application, soit 4 cœurs au total. |
| **Cluster Manager** | Attribue les ressources du cluster aux applications. | Le Master standalone (`spark://spark-master:7077`), dont l'interface est sur le port 8080. Les Workers s'y inscrivent et lancent les Executors à sa demande. |
| **SparkContext** | Point d'entrée vers le cluster : il se connecte au Cluster Manager, obtient des Executors et leur envoie les tâches. | Créé par notre `SparkSession` et accessible via `spark.sparkContext`. |

Une fois les Executors obtenus, le Driver communique directement avec eux. C'est pourquoi le conteneur `jupyter` doit être joignable par son nom d'hôte depuis les Workers.

## Deux limites de MapReduce/Hadoop corrigées par Spark

**1. Le coût des accès disque entre les étapes.** MapReduce écrit les résultats intermédiaires sur disque et enchaîne des jobs séparés, ce qui pénalise les traitements en plusieurs étapes. Spark enchaîne les transformations dans un même DAG et peut garder les données en mémoire. Dans ce projet, cela profite aux analyses qui réutilisent les mêmes commandes (Parties 2 et 3) et aux algorithmes itératifs comme PageRank (Partie 6).

**2. Un modèle limité au batch.** Un job MapReduce traite un jeu de données fini, avec une latence de plusieurs minutes au minimum. Or FastFood.ma veut suivre en continu les commandes, le chiffre d'affaires et les retards pour réaffecter les livreurs. Structured Streaming traite le flux Kafka en micro-batches avec des fenêtres et un watermark (Parties 4 et 5), et réutilise la même API que le batch.

## Résultat obtenu

*Captures à insérer : Spark Master UI avec 2 Workers actifs, console MinIO avec le bucket `lake`, sortie de `src/partie1_cluster.py`.*
