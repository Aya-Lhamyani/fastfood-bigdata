<!-- Générateur de données et traitement GraphX -->
# src

- producer.py : générateur de données
  - `--mode restaurants` : référentiel de 200 restaurants (restaurants.json)
  - `--mode file --n 50000` : historique de 50 000 événements (orders_history.jsonl)
  - `--mode kafka --rate 20` : flux temps réel vers le topic orders (5 % de retards, 2 % de doublons)
- graphx/GraphXFastFood.scala : PageRank, composantes connexes et degrés avec GraphX (Partie 6),
  lancé par spark-shell depuis notebooks/partie6_graphes.ipynb
