<!-- FastFood.ma : pipeline temps réel Spark et Kafka -->
# FastFood.ma : pipeline temps réel Spark + Kafka

Projet Écosystème Big Data 2, EMSI 5ème année (2026-2027).
Binôme : Aya Lhamyani (GitHub : Aya-Lhamyani) et Imane Lhamyani (GitHub : IMANELHAMYANI).
Encadrant : Pr. Mohammed Salihoun.

## Architecture

producer.py -> Kafka (topic orders) -> Spark Structured Streaming -> MinIO (Bronze, Silver, Gold)

- Bronze : messages Kafka bruts (JSON)
- Silver : événements nettoyés, sans doublon, enrichis avec les restaurants (Parquet par ville et date)
- Gold : 4 tables Delta Lake (commandes et CA par fenêtre de 10 min, taux d'annulation glissant,
  sessions des livreurs, retards de livraison) et exports Parquet de l'analyse de graphes

## Versions

| Composant | Version |
|---|---|
| Apache Spark | 3.5.3 (image quay.io/jupyter/pyspark-notebook:spark-3.5.3) |
| Python | 3.11 (dans le conteneur jupyter) |
| Kafka (KRaft) | 3.7.0 (apache/kafka:3.7.0) |
| MinIO | cgr.dev/chainguard/minio:latest |
| Connecteurs S3 | hadoop-aws 3.3.4 et aws-java-sdk-bundle 1.12.262 |
| Delta Lake | 3.2.1 (io.delta:delta-spark_2.12:3.2.1) |
| Connecteur Kafka | org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 |
| GraphFrames | 0.8.4 (graphframes:graphframes:0.8.4-spark3.5-s_2.12) |
| GraphX | inclus dans Spark 3.5.3 (Scala 2.12) |
| Interface (bonus) | Python 3.10 ou plus, Streamlit 1.68, pandas, pyarrow, altair |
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

6. Parties 4 et 5 (streaming) : démarrer Kafka (`docker compose up -d kafka`), puis exécuter
   notebooks/partie4_streaming.ipynb et notebooks/partie5_pipeline.ipynb dans l'ordre.
   Les notebooks lancent eux-mêmes le producteur en mode Kafka :

        python /home/jovyan/src/producer.py --mode kafka --rate 20

   Les paquets Kafka et Delta Lake sont téléchargés par Spark au premier lancement (spark.jars.packages).

7. Partie 6 (graphes) : exécuter notebooks/partie6_graphes.ipynb. La section GraphX écrit
   src/graphx/GraphXFastFood.scala et le lance avec spark-shell sur le cluster.

8. Ouvrir les interfaces :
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

## Interface web (bonus)

Application Streamlit qui lit les tables Gold dans MinIO, sans Spark.

        cd interface
        python -m venv .venv
        .venv\Scripts\python -m pip install -r requirements.txt
        .venv\Scripts\python -m streamlit run app.py

Ouvrir http://127.0.0.1:8502. Version en ligne (copie datée des résultats) :
https://fastfood-ma.streamlit.app. Pour la mettre à jour : `python en_ligne/exporter.py`, puis commit et push.

## Organisation du dépôt

- docker-compose.yml : Kafka, Spark Master et 2 Workers, MinIO, Jupyter
- notebooks/ : parties 1 à 6 (cluster, RDD, DataFrames et SQL, streaming, pipeline, graphes)
- src/producer.py : générateur de données (historique, restaurants, flux Kafka)
- src/graphx/GraphXFastFood.scala : traitement GraphX en Scala (Partie 6)
- docs/captures/ : captures et preuves des parties 1 à 6
- interface/ : application Streamlit (bonus)
- en_ligne/ : version en ligne de l'application et copie des résultats

## Avancement

- [x] Partie 1 : mise en place du cluster
- [x] Partie 2 : traitement batch avec les RDD
- [x] Partie 3 : Spark SQL et DataFrames
- [x] Partie 4 : Structured Streaming
- [x] Partie 5 : pipeline de production
- [x] Partie 6 : GraphX et GraphFrames
- [x] Bonus : interface web Streamlit

Jalon 1 (parties 1 à 3) : 29/11/2026, tag jalon1. Jalon 2 (parties 4 à 6 et soutenance) : 20/12/2026.
