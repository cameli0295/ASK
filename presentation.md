
# Présentation de l'Architecture Data - MediaStream Europe

---

## Slide 1 : Vue d'Ensemble de l'Architecture

**(Titre : Une Architecture Data Scalable et Économique sur Google Cloud)**

**Schéma de l'Architecture :**

```
[Sources de Données] -----> [Ingestion & Stockage Brut] -----> [Transformation] -----> [Analyse & Datamart] -----> [Visualisation & Cas d'Usage]
  - Logs JSON             - Google Cloud Storage (GCS)      - Dataproc (Spark)        - BigQuery                - Looker Studio
  - PostgreSQL (CDC)        (RAW Zone)                                                  (CURATED Zone)          - Marketing Analyst
  - Fichiers CSV                                                                                                - Data Scientist
```

**Principaux Composants :**
*   **Google Cloud Storage (GCS)** : Pour le stockage brut (RAW) des données, offrant une solution durable, économique et intégrée à l'écosystème GCP.
*   **Dataproc (Spark)** : Moteur de transformation ETL/ELT, choisi pour sa puissance de calcul distribué, sa flexibilité (PySpark) et sa capacité à traiter de grands volumes de données.
*   **BigQuery** : Data warehouse serverless, utilisé comme couche d'analyse (CURATED) pour sa performance, sa scalabilité et son modèle de coût à l'usage.

**Flux de Données :**
1.  **Ingestion** : Les logs JSON, l'export PostgreSQL et les fichiers CSV sont déposés quotidiennement dans GCS.
2.  **Transformation** : Un job Spark sur Dataproc lit les données brutes, les nettoie, les enrichit et les agrège.
3.  **Chargement** : Les données transformées sont écrites au format Parquet optimisé dans une zone "CLEAN" sur GCS.
4.  **Analyse** : BigQuery charge les données Parquet pour l'analyse et l'exposition via des tables et des vues.

---

## Slide 2 : Pipeline d'Ingestion Détaillé

**(Titre : Collecte Fiable et Structurée des Données)**

**Sources et Fréquence :**
*   **Logs de Visionnage (JSON)** :
    *   **Méthode** : Export quotidien des logs depuis les serveurs d'application.
    *   **Fréquence** : Toutes les 24 heures (batch).
*   **Abonnements (PostgreSQL)** :
    *   **Méthode** : Export CSV quotidien de la table des abonnements.
    *   **Fréquence** : Toutes les 24 heures.
*   **Données Marketing (CSV)** :
    *   **Méthode** : Dépôt manuel ou automatisé par l'équipe marketing dans un bucket GCS dédié.
    *   **Fréquence** : Ad-hoc (à chaque nouvelle campagne).

**Stockage sur Google Cloud Storage (GCS) :**
*   **Format Cible** : Les données sont stockées dans leur format d'origine (JSON, CSV) dans la zone RAW.
*   **Organisation (Partitionnement)** : Les données sont partitionnées par date pour faciliter les traitements incrémentaux.
    *   `gs://mediastream-europe-data/raw/logs/date=YYYY-MM-DD/`
    *   `gs://mediastream-europe-data/raw/subscriptions/date=YYYY-MM-DD/`

---

## Slide 3 : Transformations Spark et Choix Techniques

**(Titre : Création de Données de Confiance avec Spark)**

**Job Spark (PySpark) :**
*   **Lecture** : Le script lit les données brutes depuis GCS (JSON et CSV).
*   **Nettoyage** :
    *   Conversion des types de données (timestamps, nombres).
    *   Gestion des valeurs nulles.
    *   Dédoublonnage des logs pour garantir l'unicité.
*   **Enrichissement** :
    *   Jointure des logs de visionnage avec les données d'abonnement pour ajouter le contexte utilisateur (pays, type d'abonnement).
*   **Agrégation** :
    *   Calcul du temps de visionnage total par utilisateur et par jour.
*   **Écriture** :
    *   **Format de Sortie** : Parquet avec compression Snappy.
        *   **Pourquoi Parquet ?** Format colonnaire optimisé pour l'analyse, offrant de hautes performances de lecture et une bonne compression.
    *   **Destination** : Zone CLEAN sur GCS, partitionnée par pays pour optimiser les chargements dans BigQuery.
        *   `gs://mediastream-europe-data/clean/user_engagement_daily/country=France/`

---

## Slide 4 : Modélisation BigQuery et Optimisations

**(Titre : Analyse Rapide et Rentable avec BigQuery)**

**Chargement dans BigQuery :**
*   **Méthode** : Création d'une table externe dans BigQuery pointant vers les fichiers Parquet sur GCS, puis `CREATE TABLE AS SELECT` pour charger les données.

**Table Finale : `user_engagement_daily`**
*   **Modèle** : Table de faits agrégée, contenant les métriques clés de l'engagement utilisateur.

**Optimisations Clés :**
*   **Partitionnement par `viewing_date`** :
    *   **Bénéfice** : Les requêtes filtrant sur une plage de dates ne scannent que les partitions pertinentes, ce qui réduit considérablement les coûts et améliore les performances.
    *   **Exemple** : `WHERE viewing_date = "2023-01-01"`
*   **Clustering par `country` et `subscription_type`** :
    *   **Bénéfice** : Les données sont physiquement co-localisées sur le stockage, ce qui accélère les requêtes qui filtrent ou agrègent sur ces colonnes.
    *   **Exemple** : `GROUP BY country`

**Vues Analytiques :**
*   Des vues (`vw_daily_engagement_summary`, `vw_top_5_users_by_country`) sont créées pour simplifier l'accès aux données pour les analystes et garantir une logique métier cohérente.

---

## Slide 5 : Sécurité, Coûts et Prochaines Étapes

**(Titre : Gouvernance, Maîtrise des Coûts et Vision Future)**

**Sécurité & Gouvernance :**
*   **IAM (Identity and Access Management)** :
    *   **Data Engineers** : Accès en écriture sur GCS (RAW, CLEAN) et BigQuery (CURATED).
    *   **Data Analysts & Scientists** : Accès en lecture seule aux tables et vues CURATED dans BigQuery.
*   **Chiffrement** : Les données sont chiffrées au repos par défaut sur GCS et BigQuery.
*   **RGPD** : Anonymisation des données personnelles (PII) lors de la transformation Spark si nécessaire (non implémenté dans ce PoC).

**Estimation des Coûts Mensuels :**
*   **Stockage GCS (180 Go)** : ~5 €/mois
*   **Dataproc (1h/jour, cluster n1-standard-4)** : ~150 €/mois
*   **BigQuery (50 Go stockage, 500 Go scannés)** : ~3,5 €/mois
*   **Total Estimé** : **~160 €/mois** (largement sous le budget de 3 000 €/mois)

**Points de Vigilance et Optimisations :**
*   Automatiser la destruction des clusters Dataproc après exécution.
*   Utiliser des VMs préemptives sur Dataproc pour réduire les coûts de 70%.
*   Monitorer les scans BigQuery pour éviter les `SELECT *` non optimisés.

**Prochaines Étapes :**
1.  **Industrialisation** : Orchestration du pipeline avec Cloud Composer (Airflow).
2.  **Qualité des Données** : Ajout de tests de qualité des données avec `Great Expectations`.
3.  **Streaming** : Passage à une architecture de streaming avec Pub/Sub et Dataflow pour une analyse en temps réel.
4.  **Machine Learning** : Développement d'un modèle de prédiction de churn basé sur les données d'engagement.
