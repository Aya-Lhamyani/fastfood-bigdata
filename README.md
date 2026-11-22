# FastFood.ma : pipeline temps réel Spark + Kafka

Projet Écosystème Big Data 2, EMSI 5ème année (2026-2027).
Binôme : LHAMYANI Aya (GitHub : Aya-Lhamyani) et IMANELHAMYANI (GitHub).

## Architecture

producer.py -> Kafka (topic orders) -> Spark Structured Streaming -> MinIO (Bronze, Silver, Gold)

## Versions

| Composant | Version |
|---|---|
| Apache Spark | 3.5.3 (image quay.io/jupyter/pyspark-notebook:spark-3.5.3) |
| Python | à compléter (python --version dans le conteneur jupyter) |
| Kafka (KRaft) | 3.7.0 (apache/kafka:3.7.0) |
| MinIO | cgr.dev/chainguard/minio:latest |
| Delta Lake | à compléter (partie 5) |
| GraphFrames | à compléter (partie 6) |
| Docker Desktop | Docker 29.6.1, Compose v5.3.0 |

## Prérequis

- Docker Desktop
- Git
- Mémoire : configuration réglée pour une machine de 6 Go de RAM
  (WSL2 : memory=4GB, swap=6GB dans .wslconfig ; Workers Spark à 768 Mo, 1 coeur)

## Lancement

1. Cloner le dépôt : git clone https://github.com/Aya-Lhamyani/fastfood-bigdata.git
2. Démarrer l'environnement :
   docker compose up -d spark-master spark-worker-1 spark-worker-2 minio minio-init jupyter
3. Créer le topic Kafka (Kafka est démarré seulement le temps de le créer) :
   docker compose up -d kafka
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic orders --partitions 3 --replication-factor 1 --bootstrap-server kafka:9092
4. Interfaces :
   - Spark Master : http://localhost:8080
   - MinIO : http://localhost:9001 (minioadmin / minioadmin123)
   - Jupyter : http://localhost:8888/?token=emsi

## Notes de déploiement

- Les images MinIO ne sont plus publiées sur Docker Hub ni quay.io : le compose utilise
  l'image cgr.dev/chainguard/minio:latest, qui contient aussi le client mc.
- Les Workers utilisent SPARK_WORKER_DIR=/tmp/spark-work, car l'utilisateur jovyan
  n'a pas le droit d'écrire dans /usr/local/spark/work.

## Génération des données

Les données ne sont pas versionnées. Pour les régénérer :

- Historique : python src/producer.py --mode file --n 50000
- Streaming : python src/producer.py --mode kafka --rate 20

## Organisation du dépôt

- notebooks/ : parties 1 à 3 (batch)
- src/ : producer.py, streaming (parties 4 et 5), graphframes et graphx (partie 6)
- docs/captures/ : captures obligatoires

## Avancement

- [x] Partie 1 : cluster
- [x] Partie 2 : RDD
- [x] Partie 3 : Spark SQL et DataFrames
- [ ] Partie 4 : Structured Streaming
- [ ] Partie 5 : pipeline de production
- [ ] Partie 6 : GraphX et GraphFrames


