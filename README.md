# FastFood.ma : pipeline temps réel Spark + Kafka

Projet Écosystème Big Data 2, EMSI 5ème année (2026-2027).
Binôme : Aya Lhamyani (GitHub : Aya-Lhamyani) et Imane Lhamyani (GitHub : IMANELHAMYANI).
Encadrant : Pr. Mohammed Salihoun.

## Architecture

producer.py -> Kafka (topic orders) -> Spark Structured Streaming -> MinIO (Bronze, Silver, Gold)

## Versions

| Composant | Version |
|---|---|
| Apache Spark | 3.5.3 (image quay.io/jupyter/pyspark-notebook:spark-3.5.3) |
| Python | 3.11 (dans le conteneur jupyter) |
| Kafka (KRaft) | 3.7.0 (apache/kafka:3.7.0) |
| MinIO | cgr.dev/chainguard/minio:latest |
| Connecteurs S3 | hadoop-aws 3.3.4 et aws-java-sdk-bundle 1.12.262 |
| Delta Lake | à compléter (partie 5) |
| GraphFrames | à compléter (partie 6) |
| Docker Desktop | Docker 29.6.1, Compose v5.3.0 |

## Prérequis

- Docker Desktop et Git
- Mémoire : configuration réglée pour une machine de 6 Go de RAM
  (WSL2 : memory=4GB, swap=6GB dans .wslconfig ; Workers Spark à 768 Mo et 1 coeur)

## Lancement

1. Cloner le dépôt :

        git clone https://github.com/Aya-Lhamyani/fastfood-bigdata.git
        cd fastfood-bigdata

2. Démarrer le cluster Spark, MinIO et Jupyter :

        docker compose up -d spark-master spark-worker-1 spark-worker-2 minio minio-init jupyter

3. Créer le topic Kafka (Kafka est démarré seulement le temps de le créer) :

        docker compose up -d kafka
        docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic orders --partitions 3 --replication-factor 1 --bootstrap-server kafka:9092
        docker compose stop kafka

4. Générer les données (le dossier src est monté dans le conteneur jupyter) :

        docker exec jupyter python /home/jovyan/src/producer.py --mode restaurants
        docker exec jupyter python /home/jovyan/src/producer.py --mode file --n 50000

5. Copier les fichiers du dossier data dans MinIO (console http://localhost:9001, bucket lake) :
   - orders_history.jsonl dans lake/bronze/history/
   - restaurants.json dans lake/bronze/ref/

6. Ouvrir les interfaces :
   - Spark Master : http://localhost:8080
   - Spark UI de l'application : http://localhost:4040
   - MinIO : http://localhost:9001 (minioadmin / minioadmin123)
   - Jupyter : http://localhost:8888/?token=emsi

## Notes de déploiement

- Les images MinIO ne sont plus publiées sur Docker Hub ni quay.io : le compose utilise
  cgr.dev/chainguard/minio:latest, qui contient aussi le client mc.
- Les Workers utilisent SPARK_WORKER_DIR=/tmp/spark-work : l'utilisateur jovyan n'a pas
  le droit d'écrire dans /usr/local/spark/work.
- Le conteneur du Master s'appelle spark-master-fastfood pour éviter un conflit de nom
  avec un autre cluster Spark sur la même machine.
- Un seul cluster Spark ou MinIO à la fois (ports 8080, 7077, 4040, 9000 et 9001).

## Organisation du dépôt

- docker-compose.yml : Kafka, Spark Master et 2 Workers, MinIO, Jupyter
- notebooks/ : parties 1 à 3 (cluster, RDD, DataFrames et SQL)
- src/ : producer.py ; streaming (parties 4 et 5), graphframes et graphx (partie 6) à venir
- docs/captures/ : captures du jalon 1 (parties 1, 2 et 3)

## Avancement

- [x] Partie 1 : mise en place du cluster
- [x] Partie 2 : traitement batch avec les RDD
- [x] Partie 3 : Spark SQL et DataFrames
- [ ] Partie 4 : Structured Streaming
- [ ] Partie 5 : pipeline de production
- [ ] Partie 6 : GraphX et GraphFrames

Jalon 1 (parties 1 à 3) : 29/11/2026, tag jalon1. Jalon 2 (parties 4 à 6 et soutenance) : 20/12/2026.
