
-- ===================================================================================
-- Fichier SQL BigQuery pour MediaStream Europe (Version 2)
-- Auteur: Jules, Consultant Data
-- Description: Ce script contient la création des tables CURATED (enrichies avec
--              les données des campagnes), les requêtes analytiques et les vues.
-- ===================================================================================

-- ===================================================================================
-- SECTION 1 : CRÉATION DE LA TABLE CURATED
-- Description : Création de la table principale qui stockera les données nettoyées
--               issues de Spark, maintenant enrichies avec les informations des campagnes.
-- Optimisations :
--   - Partitionnement par `viewing_date`.
--   - Clustering par `country`, `subscription_type` et `campaign_name`.
-- ===================================================================================

CREATE OR REPLACE TABLE `mediastream_europe.curated.user_engagement_daily`
(
  user_id INT64,
  viewing_date DATE,
  country STRING,
  subscription_type STRING,
  campaign_id INT64,
  campaign_name STRING,
  total_watch_time_seconds INT64,
  daily_rank_in_country INT64
)
PARTITION BY viewing_date
CLUSTER BY country, subscription_type, campaign_name
OPTIONS (
  description="Table agrégée quotidiennement sur l'engagement des utilisateurs, enrichie avec les données des campagnes."
);


-- ===================================================================================
-- SECTION 2 : REQUÊTES ANALYTIQUES
-- Description : Requêtes répondant aux objectifs business de l'entreprise.
-- ===================================================================================

-- [Les requêtes 1 à 5 restent majoritairement inchangées, mais peuvent bénéficier du nouveau clustering]

-- -----------------------------------------------------------------------------------
-- Requête 1 : Suivi de la consommation par pays
-- -----------------------------------------------------------------------------------
SELECT
  country,
  SUM(total_watch_time_seconds) / 3600 AS total_watch_hours
FROM
  `mediastream_europe.curated.user_engagement_daily`
WHERE
  viewing_date BETWEEN '2023-01-01' AND '2023-01-31'
GROUP BY
  country
ORDER BY
  total_watch_hours DESC;


-- -----------------------------------------------------------------------------------
-- Requête 2 : Identification des utilisateurs les plus engagés par pays (Top 3)
-- -----------------------------------------------------------------------------------
SELECT
  viewing_date,
  user_id,
  country,
  total_watch_time_seconds
FROM
  `mediastream_europe.curated.user_engagement_daily`
WHERE
  daily_rank_in_country <= 3
ORDER BY
  viewing_date, country, daily_rank_in_country;


-- -----------------------------------------------------------------------------------
-- Requête 3 : Suivi des Utilisateurs Actifs Quotidiens (DAU)
-- -----------------------------------------------------------------------------------
SELECT
  viewing_date,
  country,
  COUNT(DISTINCT user_id) AS daily_active_users
FROM
  `mediastream_europe.curated.user_engagement_daily`
GROUP BY
  viewing_date, country
ORDER BY
  viewing_date DESC;


-- -----------------------------------------------------------------------------------
-- Requête 4 : Analyse de la Rétention J+1 (Day-1 Retention)
-- -----------------------------------------------------------------------------------
WITH DailyUsers AS (
  SELECT DISTINCT viewing_date, user_id FROM `mediastream_europe.curated.user_engagement_daily`
),
RetentionCalculation AS (
  SELECT
    user_id,
    viewing_date,
    LAG(viewing_date, 1) OVER (PARTITION BY user_id ORDER BY viewing_date) AS previous_viewing_date
  FROM DailyUsers
)
SELECT
  viewing_date,
  COUNT(DISTINCT user_id) AS active_users,
  COUNT(DISTINCT IF(DATE_DIFF(viewing_date, previous_viewing_date, DAY) = 1, user_id, NULL)) AS retained_users,
  SAFE_DIVIDE(
    COUNT(DISTINCT IF(DATE_DIFF(viewing_date, previous_viewing_date, DAY) = 1, user_id, NULL)),
    COUNT(DISTINCT user_id)
  ) * 100 AS day_1_retention_rate
FROM
  RetentionCalculation
GROUP BY
  viewing_date
ORDER BY
  viewing_date DESC;


-- -----------------------------------------------------------------------------------
-- Requête 5 : Comparaison de l'engagement par type d'abonnement
-- -----------------------------------------------------------------------------------
SELECT
  subscription_type,
  AVG(total_watch_time_seconds) / 60 AS avg_daily_watch_minutes,
  COUNT(DISTINCT user_id) AS distinct_users
FROM
  `mediastream_europe.curated.user_engagement_daily`
GROUP BY
  subscription_type
ORDER BY
  avg_daily_watch_minutes DESC;


-- -----------------------------------------------------------------------------------
-- NOUVELLE Requête 6 : Mesure de l'impact d'une campagne marketing
-- Objectif : Comparer le temps de visionnage moyen des utilisateurs exposés
--            à une campagne par rapport à ceux qui ne le sont pas.
-- -----------------------------------------------------------------------------------
SELECT
  campaign_name,
  -- Si campaign_name est NULL, l'utilisateur n'a pas été exposé
  CASE
    WHEN campaign_name IS NOT NULL THEN 'Exposé à la campagne'
    ELSE 'Non exposé'
  END AS user_segment,
  COUNT(DISTINCT user_id) AS distinct_users,
  AVG(total_watch_time_seconds) / 60 AS avg_daily_watch_minutes_per_user
FROM
  `mediastream_europe.curated.user_engagement_daily`
WHERE
  -- On analyse la période de la campagne "NewYear2023"
  viewing_date BETWEEN '2023-01-01' AND '2023-01-31'
GROUP BY
  campaign_name, user_segment
ORDER BY
  avg_daily_watch_minutes_per_user DESC;


-- ===================================================================================
-- SECTION 3 : CRÉATION DE VUES (Mises à jour)
-- Description : Les vues sont mises à jour pour inclure les nouvelles colonnes.
-- ===================================================================================

-- -----------------------------------------------------------------------------------
-- Vue 1 : Synthèse de l'engagement quotidien
-- -----------------------------------------------------------------------------------
CREATE OR REPLACE VIEW `mediastream_europe.curated.vw_daily_engagement_summary` AS
SELECT
  viewing_date,
  country,
  campaign_name,
  COUNT(DISTINCT user_id) AS daily_active_users,
  SUM(total_watch_time_seconds) / 3600 AS total_watch_hours
FROM
  `mediastream_europe.curated.user_engagement_daily`
GROUP BY
  viewing_date,
  country,
  campaign_name;


-- -----------------------------------------------------------------------------------
-- Vue 2 : Top 5 utilisateurs par pays
-- -----------------------------------------------------------------------------------
CREATE OR REPLACE VIEW `mediastream_europe.curated.vw_top_5_users_by_country` AS
SELECT
  viewing_date,
  user_id,
  country,
  total_watch_time_seconds
FROM
  `mediastream_europe.curated.user_engagement_daily`
WHERE
  daily_rank_in_country <= 5;
