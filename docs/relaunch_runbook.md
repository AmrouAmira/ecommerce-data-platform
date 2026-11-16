# Runbook de Relance et Reprise après Incident

Ce document détaille les procédures opérationnelles de reprise sur incident pour le pipeline batch local et l'orchestration Apache Airflow.

---

## 1. Principes d'Idempotence et Sécurité des Données

La plateforme est conçue selon un principe d'**idempotence absolue** : toute tâche ou étape du pipeline peut être relancée un nombre arbitraire de fois sans risque de duplication de données ou d'incohérence financière.

| Couche | Stratégie d'Idempotence | Comportement en cas de ré-exécution |
|---|---|---|
| **Bronze** | `mode("overwrite")` ou partitions temporelles | Remplace les fichiers Parquet de l'entité sans altérer le schéma |
| **Silver** | Déduplication par fenêtre `Window.partitionBy(PK).orderBy(ingestion_ts.desc())` | Conserve toujours la version la plus récente de chaque enregistrement |
| **Rejects** | `mode("overwrite")` | Ré-évalue la quarantaine et ré-écrit l'état exact des anomalies |
| **Gold** | `mode("overwrite")` | Recalcule les agrégations déterministes à partir de Silver |
| **PostgreSQL / Relational** | `TRUNCATE TABLE` + `INSERT` transactionnel | Vide la table cible puis réinsère le mart frais dans la même transaction |

---

## 2. Procédure de Relance : Pipeline Batch Standalone

### Cas A : Relance Complète du Pipeline
Si le pipeline complet a été interrompu ou si des données sources corrigées ont été déposées dans `data/raw/` :
```powershell
.\.venv\Scripts\python.exe run_pipeline.py
```
Le runner ré-exécute les 4 étapes séquentiellement, affiche les métriques de lignes (lues / écrites / rejetées) et vérifie la réconciliation comptable.

### Cas B : Relance Ciblée par Étape

1. **Échec lors de l'Ingestion Bronze (`ingest_bronze.py`)** :
   - *Cause courante* : fichier CSV manquant ou format d'en-tête invalide.
   - *Action* : déposer le fichier corrigé dans `data/raw/` et relancer :
     ```powershell
     .\.venv\Scripts\python.exe src/ingestion/ingest_bronze.py
     ```
2. **Échec lors de la Transformation Silver (`silver.py`)** :
   - *Cause courante* : échec de cast ou partition corrompue.
   - *Action* : vérifier les logs de quarantaine et exécuter :
     ```powershell
     .\.venv\Scripts\python.exe src/transformations/silver.py
     ```
3. **Échec lors de la Génération Gold (`gold.py`)** :
   - *Action* : relancer la génération des 3 datamarts :
     ```powershell
     .\.venv\Scripts\python.exe src/transformations/gold.py
     ```
4. **Échec lors du Chargement Base de Données (`load_postgres.py`)** :
   - *Cause courante* : service PostgreSQL inaccessible ou identifiants erronés.
   - *Action* : vérifier `.env` ou basculer en mode SQLite :
     ```powershell
     # Avec PostgreSQL
     .\.venv\Scripts\python.exe src/loading/load_postgres.py

     # Avec SQLite
     .\.venv\Scripts\python.exe src/loading/load_postgres.py --sqlite ecommerce.db
     ```

---

## 3. Procédure de Relance : Apache Airflow

En environnement conteneurisé (`docker compose up`), le DAG `ecommerce_batch_pipeline` gère la détection d'erreurs et permet une reprise sans ré-exécuter l'amont valide.

### Étape 1 : Diagnostic de la tâche en rouge (`failed`)
1. Ouvrir l'interface Airflow : `http://localhost:8080` (identifiants `airflow` / `airflow`).
2. Cliquer sur le DAG `ecommerce_batch_pipeline`, puis sur l'onglet **Grid** ou **Graph**.
3. Repérer la tâche avec le statut rouge (`failed`).
4. Cliquer sur la tâche, puis sélectionner l'onglet **Logs** pour lire le message d'erreur explicite.

### Étape 2 : Résolution de la cause
- **Si `check_input_files` a échoué** : un fichier CSV est absent ou vide (taille = 0 octet) dans `data/raw/`. Déposer le fichier CSV valide dans le répertoire partagé `data/raw/`.
- **Si `load_postgres` a échoué** : vérifier que le conteneur `postgres` est actif (`docker compose ps`).

### Étape 3 : Relance ciblée via l'interface Airflow (Clear Task)
1. Dans l'UI Airflow, cliquer sur le carré rouge correspondant à la tâche échouée.
2. Cliquer sur le bouton **Clear**.
3. Dans la boîte de dialogue de confirmation :
   - Cocher **Downstream** (pour relancer les étapes aval dépendantes).
   - Décocher **Upstream** (afin de conserver les résultats des étapes amont déjà réussies).
   - Cliquer sur **Clear**.
4. Airflow bascule la tâche au statut `queued` puis `running`.
5. Vérifier que la tâche et toutes les tâches aval passent au vert (`success`).

### Étape 4 : Relance via CLI Airflow (Alternative terminal)
Si l'interface web n'est pas utilisée, la relance peut être déclenchée depuis le terminal :
```bash
# Relancer une tâche spécifique et son aval
docker compose exec airflow-webserver airflow tasks clear \
  -d \
  -t check_input_files \
  -s 2026-11-15 \
  ecommerce_batch_pipeline
```
