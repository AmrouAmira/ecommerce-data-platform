# Cahier des Charges Technique & Fonctionnel : Extension Streaming Big Data

**Projet :** E-Commerce Data Engineering Platform  
**Document :** Cahier des charges pour l'évaluation académique & technique  
**Format officiel :** Disponible en version PDF téléchargeable : [`docs/Cahier_des_Charges_Streaming_BigData.pdf`](file:///c:/Users/LENOVO/Desktop/Ecommerce_Data_Engineering/docs/Cahier_des_Charges_Streaming_BigData.pdf)  
**Moteur de calcul :** Apache PySpark 4.2 (Structured Streaming)  
**Broker de messages :** Apache Kafka 3.7 en mode KRaft (avec mode de simulation fichier sans dépendance externe)  

---

## 1. Contexte & Problématique Métier

Dans un écosystème e-commerce moderne, le traitement batch quotidien (T+1) ne suffit plus pour capturer la valeur immédiate du comportement d'achat des clients :
- **Analyse du Clickstream en direct** : suivi des consultations d'articles (`view`), ajouts (`add_to_cart`) et retraits du panier (`remove_from_cart`), recherches (`search`) et achats (`purchase`).
- **Détection des frictions d'achat en temps réel** : surveillance immédiate des anomalies de conversion et des abandons de panier.
- **Réactivité commerciale** : identification instantanée des produits à fort trafic pour alimenter le merchandising et l'approvisionnement.

---

## 2. Objectifs Pédagogiques & Compétences Big Data Visées

1. **Moteur Déclaratif Structured Streaming** : Utilisation de l'API standard PySpark Streaming basée sur le modèle d'exécution en micro-batchs.
2. **Architecture Événementielle Kafka** : Gestion de flux distribués, partitions, désérialisation JSON et tolérance aux déconnexions.
3. **Gestion du Temps Événement (Event Time) & Watermarking** : Prise en compte de l'heure réelle de génération de l'événement et politique d'éviction des données en retard (`withWatermark`).
4. **Enrichissement Stream-Static Join** : Croisement en continu du flux d'événements avec le catalogue de référence des produits issu de la couche Silver.
5. **Tolérance aux Pannes & Idempotence** : Utilisation du mécanisme de *Write-Ahead Logging* et de checkpoints pour garantir la reprise après incident sans perte de données.
6. **Multi-Sink Serving** : Persistance dans le Data Lake Parquet et alimentation de tables de synthèse pour le requêtage SQL.

---

## 3. Spécifications Fonctionnelles (SF-01 à SF-06)

| Code | Intitulé | Exigence & Comportement Attendu |
|---|---|---|
| **SF-01** | **Génération & Ingestion continue** | Le producteur émet des événements représentatifs du cycle d'achat client (`view`, `add_to_cart`, `purchase`, `search`, `remove_from_cart`) à un débit et un volume paramétrables. |
| **SF-02** | **Schéma strict & Résilience aux anomalies** | Application d'un `EVENT_SCHEMA` strict. Les messages corrompus (JSON tronqué, champ `event_id` vide, `event_type` inconnu, horodatage invalide) sont isolés et comptabilisés sans interrompre le streaming. |
| **SF-03** | **Protection des données (RGPD)** | Pseudonymisation cryptographique à sens unique (`SHA-256`) du `customer_id` dès l'émission de l'événement. |
| **SF-04** | **Enrichissement Stream-Static** | Jointure en continu avec le référentiel de produits (`silver/products`) pour associer le libellé et la catégorie d'article à chaque interaction. |
| **SF-05** | **Fenêtrage temporel & Watermarking** | Agrégation par fenêtre basculante de 1 minute (`tumbling window`) avec un seuil de retard maximal de 2 minutes (`watermark`). |
| **SF-06** | **Persistance Multi-Sink** | Stockage Parquet partitionné avec checkpoints dans le Data Lake (`data/streaming/events_aggregated/`) et mise à disposition pour le monitoring. |

---

## 4. Spécifications Techniques & Schémas

### 4.1. Schéma d'Ingestion des Événements (`stream_events`)
```python
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("customer_id_anonymized", StringType(), True),
])
```

### 4.2. Schéma de Sortie Enrichie et Agrégée
```text
+-------------------+-------------------+----------------+---------------+-----------+
| window_start      | window_end        | event_type     | category      | event_count|
+-------------------+-------------------+----------------+---------------+-----------+
| 2026-11-15 10:00  | 2026-11-15 10:01  | view           | Electronics   | 14        |
| 2026-11-15 10:00  | 2026-11-15 10:01  | purchase       | Clothing      | 5         |
+-------------------+-------------------+----------------+---------------+-----------+
```

---

## 5. Matrice de Validation des Tests

- `test_producer_event_generation` : vérification de la structure et conformité des événements générés.
- `test_producer_anomaly_injection` : vérification de la capacité à injecter des anomalies intentionnelles.
- `test_consumer_filter_invalid_events` : vérification du filtrage des événements invalides par PySpark.
- `test_consumer_aggregation_batch` : vérification des regroupements par fenêtre temporelle.
- `test_stream_static_enrichment` : validation de la jointure en continu avec le catalogue statique.
