# Projet BD - Détection de fraude en streaming

Ce projet présente une architecture de détection de fraude basée sur des flux Kafka et Spark Streaming, avec un stockage HDFS/Hive et une infrastructure Docker pour Kafka, Zookeeper, Hadoop, Spark, PostgreSQL et Hive.

## Structure du dépôt

- `data/` : dossier de données local (non documenté ici, à utiliser si nécessaire)
- `docker/docker-compose.yml` : orchestration Docker des services Big Data
- `postgres-driver/` : pilote JDBC PostgreSQL nécessaire pour Hive Metastore
- `producer/producer_fraude.py` : script Python qui envoie des transactions vers Kafka
- `spark-consumer/fraud_detection.py` : application Spark Structured Streaming qui lit Kafka, calcule des scores de fraude et écrit les résultats

## Fonctionnement global

1. `docker-compose` démarre l'infrastructure Big Data :
   - `zookeeper`
   - `kafka`
   - `namenode` / `datanode` HDFS
   - `spark-master` / `spark-worker`
   - `postgres` pour Metastore
   - `hive-metastore`
   - `hiveserver2`

2. Le producteur Python charge un dataset de fraude depuis :
   - `archive.zip` local, si disponible
   - sinon depuis Kaggle via `kagglehub`

3. Le producteur normalise les colonnes et envoie des transactions Kafka sur le topic `transactions-bancaires`.

4. L'application Spark lit le flux Kafka, parse les messages JSON, calcule un score de fraude, filtre les transactions frauduleuses et :
   - affiche les résultats dans la console
   - écrit les données frauduleuses au format Parquet sur HDFS

## Services Docker clés

- Kafka accessible depuis l'hôte sur `localhost:29092`
- HDFS NameNode accessible sur `http://localhost:9870`
- Spark Master accessible sur `http://localhost:8080`
- Hive Metastore accessible sur `http://localhost:9083`
- HiveServer2 accessible sur `localhost:10000`

## Dépendances Python

Les scripts Python utilisent au minimum :

- `kafka-python`
- `pandas`
- `kagglehub`
- `pyspark`

Il est recommandé d'utiliser un environnement virtuel Python :

```bash
python -m venv .venv
source .venv/Scripts/activate
pip install kafka-python pandas kagglehub pyspark
```

## Exécution

### 1. Démarrer les services Docker

```bash
cd docker
docker-compose up -d
```

Assurez-vous que tous les services sont bien démarrés avant la suite.

### 2. Lancer le producteur

```bash
cd ../producer
python producer_fraude.py
```

Ce script va charger le dataset, sélectionner des transactions et les publier sur Kafka.

### 3. Lancer le consommateur Spark

```bash
cd ../spark-consumer
python fraud_detection.py
```

Par défaut, le consommateur se connecte à `kafka:9092`, lit le topic `transactions-bancaires`, et écrit les données frauduleuses sur HDFS via `hdfs://namenode:9000/user/streaming/fraudes_detectees`.

## Configuration importante

- Le producteur envoie les messages sur `localhost:29092`.
- Spark lit Kafka depuis `kafka:9092` dans le réseau Docker.
- Les chemins HDFS sont configurés par défaut dans `spark-consumer/fraud_detection.py`.

## Notes

- Si `archive.zip` est présent à la racine du projet, il sera utilisé en priorité pour charger le dataset.
- Si le dataset n'est pas trouvé localement, la récupération est tentée via Kaggle.
- Le calcul de `fraud_score` attribue un score 3 aux transactions labellisées frauduleuses, plus 1 si le montant dépasse 5000.
- Les alertes sont catégorisées en `HIGH`, `MEDIUM` ou `LOW`.

## Améliorations possibles

- Ajouter une gestion plus complète des erreurs Kafka/HDFS.
- Enrichir le modèle de scoring avec des règles supplémentaires.
- Sauvegarder les résultats dans Hive ou PostgreSQL pour analyse.
- Ajouter une interface de visualisation ou un tableau de bord.
