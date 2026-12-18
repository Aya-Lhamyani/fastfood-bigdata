# Lecture des tables Gold dans MinIO (Delta et Parquet), sans Spark
"""Lecture des tables du projet, dans MinIO ou dans une copie locale (version en ligne).

FASTFOOD_COPIE : dossier d'une copie créée par en_ligne/exporter.py. S'il est absent, on lit MinIO.
"""
import json
import os
import re
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import unquote

import pandas as pd
import pyarrow.dataset as ds
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import streamlit as st

HOTE = os.environ.get("MINIO_HOTE", "localhost:9000")
CLE = os.environ.get("MINIO_CLE", "minioadmin")
SECRET = os.environ.get("MINIO_SECRET", "minioadmin123")
COPIE = os.environ.get("FASTFOOD_COPIE")
BUCKET = "lake"


def infos_copie():
    """Date de la copie et nombre de messages des couches Bronze et Silver."""
    return json.loads((Path(COPIE) / "infos.json").read_text(encoding="utf-8"))


def connexion():
    if COPIE:
        return pafs.SubTreeFileSystem(Path(COPIE).as_posix(), pafs.LocalFileSystem())
    return pafs.S3FileSystem(access_key=CLE, secret_key=SECRET, endpoint_override=HOTE,
                             scheme="http", region="us-east-1", connect_timeout=5, request_timeout=20)


def fichiers_actifs(s3, racine):
    """Rejoue le journal _delta_log : fichiers de la version courante et numéro de version.

    Chaque commit JSON ajoute (add) ou retire (remove) des fichiers Parquet. Un checkpoint
    résume les commits précédents : on part du dernier, puis on applique les suivants.
    """
    noms = [f.base_name for f in s3.get_file_info(pafs.FileSelector(f"{racine}/_delta_log"))]
    commits = sorted(n for n in noms if re.fullmatch(r"\d{20}\.json", n))
    points = [n for n in noms if re.fullmatch(r"\d{20}\.checkpoint\.parquet", n)]
    actifs, version = {}, -1

    def ajouter(action):
        if action.get("deletionVector"):
            raise NotImplementedError("Table Delta avec deletion vectors : lecture non prise en charge.")
        actifs[action["path"]] = dict(action.get("partitionValues") or {})

    if points:
        dernier = max(points)
        version = int(dernier[:20])
        for ligne in pq.read_table(f"{racine}/_delta_log/{dernier}", filesystem=s3, columns=["add"]).to_pylist():
            if ligne["add"] and ligne["add"].get("path"):
                ajouter(ligne["add"])
    for nom in commits:
        numero = int(nom[:20])
        if numero <= version:
            continue
        if numero != version + 1:
            raise ValueError(f"Journal Delta incomplet : version {version + 1} absente.")
        with s3.open_input_stream(f"{racine}/_delta_log/{nom}") as flux:
            actions = [json.loads(x) for x in flux.read().decode("utf-8").splitlines() if x.strip()]
        for action in actions:
            if "remove" in action:
                actifs.pop(action["remove"]["path"], None)
        for action in actions:
            if "add" in action:
                ajouter(action["add"])
        version = numero
    if version < 0:
        raise FileNotFoundError(f"{racine}/_delta_log")
    return actifs, version


@st.cache_data(ttl=300, show_spinner="Lecture de MinIO...")
def lire_delta(dossier):
    """Table Delta de la couche Gold, avec son numéro de version."""
    s3, racine = connexion(), f"{BUCKET}/gold/{dossier}"
    actifs, version = fichiers_actifs(s3, racine)
    if not actifs:
        raise ValueError(f"La table {dossier} est vide.")
    morceaux = []
    for chemin, partitions in actifs.items():
        morceau = pq.ParquetFile(s3.open_input_file(f"{racine}/{unquote(chemin)}")).read().to_pandas()
        morceaux.append(morceau.assign(**partitions))
    df = pd.concat([m for m in morceaux if len(m)] or morceaux[:1], ignore_index=True)
    for c in df.columns:
        if isinstance(df[c].dtype, pd.DatetimeTZDtype):
            df[c] = df[c].dt.tz_convert("UTC").dt.tz_localize(None)
    return df, version


@st.cache_data(ttl=300, show_spinner="Lecture de MinIO...")
def lire_parquet(dossier):
    """Export Parquet de l'analyse de graphes (Partie 6)."""
    s3 = connexion()
    chemin = f"{BUCKET}/gold/graph_analysis/{dossier}"
    fichiers = [f.path for f in s3.get_file_info(pafs.FileSelector(chemin))
                if f.path.endswith(".parquet")]
    if not fichiers:
        raise FileNotFoundError(chemin)
    return ds.dataset(fichiers, filesystem=s3, format="parquet").to_table().to_pandas()


def fichiers_flux(s3, racine):
    """Fichiers validés par un flux Spark : on rejoue son journal _spark_metadata."""
    noms = [f.base_name for f in s3.get_file_info(pafs.FileSelector(f"{racine}/_spark_metadata"))]
    lots = {int(n.split(".")[0]): n for n in sorted(noms) if re.fullmatch(r"\d+(\.compact)?", n)}
    compacts = [i for i, n in lots.items() if n.endswith(".compact")]
    depart = max(compacts) if compacts else min(lots)
    chemins = []
    for i in sorted(i for i in lots if i >= depart):
        with s3.open_input_stream(f"{racine}/_spark_metadata/{lots[i]}") as flux:
            lignes = flux.read().decode("utf-8").splitlines()[1:]
        chemins += [json.loads(x)["path"] for x in lignes if x.strip()]
    relatif = racine.split("/", 1)[1]
    return [f"{racine}/{unquote(c.split(relatif + '/', 1)[1])}" for c in chemins]


@st.cache_data(ttl=300, show_spinner="Comptage des messages...")
def compter_flux(dossier):
    """Nombre de lignes d'une couche écrite en continu (JSON pour Bronze, Parquet pour Silver)."""
    if COPIE:
        return infos_copie()["comptages"][dossier]
    s3 = connexion()

    def compter(chemin):
        if chemin.endswith(".parquet"):
            return pq.ParquetFile(s3.open_input_file(chemin)).metadata.num_rows
        with s3.open_input_stream(chemin) as flux:
            return sum(1 for x in flux.read().splitlines() if x.strip())

    with ThreadPoolExecutor(8) as travailleurs:
        return sum(travailleurs.map(compter, fichiers_flux(s3, f"{BUCKET}/{dossier}")))


@st.cache_data(ttl=300, show_spinner="Lecture du journal Delta...")
def historique(dossier):
    """Commits de la table Delta : version, date et opération."""
    s3, racine = connexion(), f"{BUCKET}/gold/{dossier}/_delta_log"
    lignes = []
    for f in s3.get_file_info(pafs.FileSelector(racine)):
        if not re.fullmatch(r"\d{20}\.json", f.base_name):
            continue
        with s3.open_input_stream(f.path) as flux:
            actions = [json.loads(x) for x in flux.read().decode("utf-8").splitlines() if x.strip()]
        info = next((a["commitInfo"] for a in actions if "commitInfo" in a), {})
        lignes.append({"version": int(f.base_name[:20]), "operation": info.get("operation", "inconnue"),
                       "date": pd.to_datetime(info.get("timestamp"), unit="ms"),
                       "ajoutes": sum("add" in a for a in actions), "retires": sum("remove" in a for a in actions)})
    return pd.DataFrame(lignes).sort_values("version", ascending=False)
