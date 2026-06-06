Cette partie permet d'analyser les transactions frauduleuses détectées par Spark Streaming.
Les données sont stockées dans HDFS au format Parquet :
hdfs://namenode:9000/user/streaming/fraudes
Hive crée une table externe pointant vers ce dossier afin d'effectuer des analyses SQL.s
Les statistiques produites permettent :
- de compter les fraudes ;
- d'analyser les niveaux d'alerte ;
- de calculer les montants moyens et maximaux ;
- d'identifier les principales causes de fraude.