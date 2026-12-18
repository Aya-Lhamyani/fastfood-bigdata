# Copie les résultats de MinIO dans en_ligne/donnees pour la version en ligne
"""Copie les résultats de MinIO dans en_ligne/donnees, pour la version en ligne.

À lancer sur le PC, MinIO démarré :  interface\\.venv\\Scripts\\python en_ligne\\exporter.py
"""
import json
import logging
import os
import shutil
import sys
from datetime import datetime
from pathlib import Path
from urllib.parse import unquote

os.environ.pop("FASTFOOD_COPIE", None)  # on lit toujours MinIO ici
ICI = Path(__file__).resolve().parent
sys.path.insert(0, str(ICI.parent / "interface"))
logging.disable(logging.WARNING)

import pyarrow.fs as pafs  # noqa: E402

import lecture  # noqa: E402

DELTA = ["kpi_city_10min", "cancel_rate_sliding", "courier_sessions", "delivery_delay"]
GRAPHE = ["city_summary", "rankings", "graphx_metrics", "motifs"]
COUCHES = ["bronze/orders_raw", "silver/orders_clean"]


def lister(s3, dossier):
    return [f.path for f in s3.get_file_info(pafs.FileSelector(dossier)) if f.type == pafs.FileType.File]


def main():
    s3 = lecture.connexion()
    chemins = []
    for table in DELTA:
        racine = f"{lecture.BUCKET}/gold/{table}"
        actifs, version = lecture.fichiers_actifs(s3, racine)
        chemins += lister(s3, f"{racine}/_delta_log") + [f"{racine}/{unquote(c)}" for c in actifs]
        print(f"{table} : version {version}")
    for table in GRAPHE:
        chemins += [c for c in lister(s3, f"{lecture.BUCKET}/gold/graph_analysis/{table}") if c.endswith(".parquet")]
    comptages = {c: lecture.compter_flux.__wrapped__(c) for c in COUCHES}

    # La nouvelle copie ne remplace l'ancienne qu'une fois complète.
    temporaire, finale = ICI / "donnees_tmp", ICI / "donnees"
    shutil.rmtree(temporaire, ignore_errors=True)
    for chemin in chemins:
        cible = temporaire / chemin
        cible.parent.mkdir(parents=True, exist_ok=True)
        with s3.open_input_stream(chemin) as source:
            cible.write_bytes(source.read())
    infos = {"date": f"{datetime.now():%d/%m/%Y à %H:%M}", "comptages": comptages}
    (temporaire / "infos.json").write_text(json.dumps(infos, ensure_ascii=False, indent=2), encoding="utf-8")
    if finale.exists():
        shutil.rmtree(finale)
    temporaire.rename(finale)

    taille = sum(f.stat().st_size for f in finale.rglob("*") if f.is_file()) / 1e6
    print(f"Bronze : {comptages[COUCHES[0]]}   Silver : {comptages[COUCHES[1]]}")
    print(f"Copie terminée : {len(chemins)} fichiers, {taille:.1f} Mo")


if __name__ == "__main__":
    try:
        main()
    except OSError as erreur:
        sys.exit(f"Copie impossible : MinIO est-il démarré (docker compose up -d minio) ?\n{str(erreur)[:300]}")
