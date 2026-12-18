<!-- Captures et preuves des parties 1 à 6 -->
# Captures des jalons 1 et 2

| Fichiers | Partie | Contenu |
|---|---|---|
| p1_spark_master_2workers.png, p1_minio_bucket_lake.png | Partie 1 | Spark Master avec 2 Workers actifs et bucket lake dans MinIO (captures obligatoires) |
| p1_kafka_topic_orders.png, p1_notebook_sparksession.png, p1_spark_app_running.png | Partie 1 | topic Kafka à 3 partitions, SparkSession, application en cours d'exécution |
| p2_dag_stages.png | Partie 2 | DAG et stages du calcul du CA par ville (reduceByKey) |
| p3_dag_stages.png | Partie 3 | DAG et stages de la requête avec jointure |
| p3_explain_true_1.png, p3_explain_true_2.png | Partie 3 | explain(True) : plans logique, optimisé et physique |
| p3_sql_plan.jpeg | Partie 3 | plan SQL avec BroadcastHashJoin |
| p3_parquet_partitionne_minio.png | Partie 3 | Parquet partitionné par ville dans MinIO (couche Silver) |
| p4_console_microbatches.png | Partie 4 | sink console avec plusieurs micro-batches successifs (capture obligatoire) |
| p4_bronze_json_minio.png, p4_checkpoint_minio.png | Partie 4 | fichiers JSON de Bronze et checkpoint dans MinIO |
| p4_agregation_complete.png, p4_watermark_exemple_1.png | Partie 4 | mode complete et événement en retard ignoré par le watermark |
| p5_mc_ls_lake.png | Partie 5 | mc ls --recursive local/lake/ : couches Bronze, Silver et Gold (capture obligatoire) |
| p5_describe_history.png | Partie 5 | DESCRIBE HISTORY sur la table Delta Gold (capture obligatoire) |
| p5_consumer_groups.png | Partie 5 | kafka-consumer-groups.sh --describe (capture obligatoire) |
| p5_reprise_avant.png, p5_reprise_apres.png | Partie 5 | reprise après arrêt : comptages Kafka, Bronze et Silver |
| p6_modele_graphe.png | Partie 6 | modèle du graphe FastFood.ma |
| p6_graphframes_motifs.png | Partie 6 | motifs de parcours de livraison avec GraphFrames |
| p6_graphx_centralite.png, p6_graphx_centralite2.png | Partie 6 | centralité GraphX (PageRank, composantes) |
| p6_comparaison_degres.png | Partie 6 | comparaison des degrés GraphX et GraphFrames |
| p6_exports_parquet.png | Partie 6 | exports Parquet de l'analyse de graphes |
| p6_visualisation_ville.png | Partie 6 | visualisation par ville |
