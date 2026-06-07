USE fraude_db;
--afficher le nombre total de fraudes
SELECT COUNT(*) AS total_fraudes
FROM alertes_fraudes;
--afficher la repartition par niveau d'alerte
SELECT alert_level,COUNT(*) AS nombre
FROM alertes_fraudes
GROUP BY alert_level;
--afficher le montant moyen des fraudes
SELECT AVG(Amount) AS montant_moyen
FROM alertes_fraudes;
--afficher le montant maximal
SELECT MAX(Amount) AS montant_max
FROM alertes_fraudes;
--afficher le score moyen
SELECT AVG(fraud_score) AS score_moyen
FROM alertes_fraudes;
--afficher le raisons des fraudes
SELECT reason,COUNT(*) AS nombre
FROM alertes_fraudes
GROUP BY reason;