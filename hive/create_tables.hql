CREATE DATABASE IF NOT EXISTS fraude_db;
USE fraude_db;

CREATE EXTERNAL TABLE IF NOT EXISTS alertes_fraudes (
    `Time` DOUBLE,
    Amount DOUBLE,
    `Class` INT,
    fraud_score INT,
    alert_level STRING,
    reason STRING
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/user/streaming/fraudes';