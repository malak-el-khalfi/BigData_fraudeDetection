import json
import time
import zipfile
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer
import kagglehub

KAFKA_SERVER = 'localhost:29092'
TOPIC = 'transactions-bancaires'
DATASET = "kartik2112/fraud-detection"
MAX_TRANSACTIONS = 1
PROJECT_ROOT = Path(__file__).resolve().parents[1]
LOCAL_ARCHIVE = PROJECT_ROOT / "archive.zip"


def load_fraud_dataset():
    if LOCAL_ARCHIVE.exists():
        print(f"Lecture du dataset local : {LOCAL_ARCHIVE}")
        with zipfile.ZipFile(LOCAL_ARCHIVE) as archive:
            with archive.open("fraudTrain.csv") as csv_file:
                df = pd.read_csv(csv_file)
        return normalize_dataset(df, LOCAL_ARCHIVE)

    dataset_path = Path(kagglehub.dataset_download(DATASET))
    csv_files = list(dataset_path.glob("*.csv"))

    if not csv_files:
        raise FileNotFoundError(f"Aucun fichier CSV trouve dans {dataset_path}")

    csv_path = next((path for path in csv_files if path.name == "fraudTrain.csv"), csv_files[0])
    print(f"Lecture du fichier Kaggle : {csv_path}")

    df = pd.read_csv(csv_path)
    return normalize_dataset(df, csv_path)


def normalize_dataset(df, source):
    if {"Time", "Amount", "Class"}.issubset(df.columns):
        return df[["Time", "Amount", "Class"]]

    if {"unix_time", "amt", "is_fraud"}.issubset(df.columns):
        return df.rename(
            columns={
                "unix_time": "Time",
                "amt": "Amount",
                "is_fraud": "Class",
            }
        )[["Time", "Amount", "Class"]]

    raise ValueError(f"Colonnes non reconnues dans {source}: {list(df.columns)}")

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

df = load_fraud_dataset()
df_to_send = df[df["Class"] == 1].head(MAX_TRANSACTIONS)

if df_to_send.empty:
    df_to_send = df.head(MAX_TRANSACTIONS)

print(f"Envoi de {MAX_TRANSACTIONS} transaction(s) depuis le dataset Kaggle...")

try:
    for index, row in df_to_send.iterrows():

        transaction = {
            "Time": float(row["Time"]),
            "Amount": float(row["Amount"]),
            "Class": int(row["Class"])
        }

        producer.send(TOPIC, value=transaction)
        print("Transaction envoyée :", transaction)

        time.sleep(0.5)

except KeyboardInterrupt:
    print("Arrêt du script.")

finally:
    producer.close()
