# Guide des Captures d'Écran pour la Démonstration & le Portfolio

Ce document dresse l'inventaire des 5 captures d'écran à réaliser pour illustrer le bon fonctionnement de la plateforme dans les présentations de portfolio, le README et les entretiens techniques.

Toutes les images sont à placer dans le dossier :
`docs/screenshots/`

---

## Inventaire des Captures d'Écran

| Réf | Nom du fichier | Écran / Composant à capturer | Description & Éléments visuels clés à mettre en valeur |
|---|---|---|---|
| **IMG-01** | `airflow_dag_graph.png` | Airflow Web UI : Graph View | Vue graphique du DAG `ecommerce_batch_pipeline` avec la chaîne linéaire de 6 tâches au statut vert (`success`). Met en valeur l'orchestration propre et sans boucle. |
| **IMG-02** | `airflow_task_logs.png` | Airflow Web UI : Task Logs (`transform_silver`) | Onglet de logs de la tâche Silver montrant le décompte exact des lignes lues, écrites et la ventilation des rejets par `reject_reason`. Démontre l'observabilité. |
| **IMG-03** | `benchmark_terminal.png` | Console Terminal / PowerShell | Exécution de `python scripts/benchmark.py` avec le tableau récapitulatif officiel (profil machine Intel 20 cœurs, 15.7 GB RAM, durée totale ~22.6 s). |
| **IMG-04** | `sql_financial_reconciliation.png` | DBeaver / psql / terminal SQL | Résultat de la requête `Query 4` de `sql/demo_queries.sql` affichant `reconciliation_variance = 0.00` et le statut `RECONCILED (ZERO DISCREPANCY)`. |
| **IMG-05** | `spark_streaming_window.png` | Terminal Spark Streaming / Parquet | Sortie console de `python src/streaming/consumer.py --verify-only` affichant la table des fenêtres 1 minute (`window_start`, `window_end`, `event_type`, `event_count`). |

---

## Instructions de Réalisation

### 1. `airflow_dag_graph.png`
1. Lancer Airflow via Docker Compose : `docker compose up -d`.
2. Ouvrir `http://localhost:8080` (identifiants `airflow` / `airflow`).
3. Déclencher le DAG `ecommerce_batch_pipeline` via le bouton **Trigger DAG**.
4. Une fois le run terminé, aller sur l'onglet **Graph**.
5. Capturer la vue d'ensemble avec toutes les étapes vertes.

### 2. `airflow_task_logs.png`
1. Dans l'onglet **Grid** ou **Graph**, cliquer sur la boîte verte `transform_silver`.
2. Cliquer sur le bouton **Log**.
3. Sélectionner la section affichant les lignes :
   `Entity: orders | Read: ... | Written: ... | Rejected: ...`
   et la ventilation `Reason 'duplicate_record': ...`.
4. Effectuer la capture.

### 3. `benchmark_terminal.png`
1. Ouvrir PowerShell dans le répertoire du projet.
2. Exécuter : `.\.venv\Scripts\python.exe scripts/benchmark.py`.
3. Capturer la console avec le tableau officiel de benchmark.

### 4. `sql_financial_reconciliation.png`
1. Ouvrir DBeaver ou le client psql pointant sur la base.
2. Exécuter la requête `sql/demo_queries.sql` (Requête 4).
3. Capturer la grille de résultats montrant l'écart `0.00`.

### 5. `spark_streaming_window.png`
1. Exécuter : `.\.venv\Scripts\python.exe src/streaming/consumer.py --verify-only`.
2. Capturer le tableau PySpark des fenêtres glissantes agrégées.
