
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, sum, dense_rank, desc, expr
from pyspark.sql.window import Window

# Configuration du logging pour suivre l'exécution du script
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def process_data(spark: SparkSession, raw_data_path: str, clean_data_path: str):
    """
    Lit les données brutes depuis les sources, applique les transformations
    et écrit les données nettoyées au format Parquet.
    """
    # --- 1. Lecture des Données Brutes ---
    logging.info("Début de la lecture des données brutes...")
    try:
        logs_df = spark.read.json(f"{raw_data_path}/logs/viewing_logs.json")
        subscriptions_df = spark.read.option("header", "true").csv(f"{raw_data_path}/subscriptions/subscriptions.csv")
        campaigns_df = spark.read.option("header", "true").csv(f"{raw_data_path}/marketing/campaigns.csv")
        logging.info("Lecture des sources de données brutes terminée avec succès.")
    except Exception as e:
        logging.error(f"Erreur lors de la lecture des données brutes : {e}")
        return

    # --- 2. Transformations des Données ---
    logging.info("Début des transformations de données...")

    # Transformation 1 : Nettoyage et conversion des types de données
    logs_df = logs_df.withColumn("timestamp", to_timestamp(col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss'Z'")) \
                     .withColumn("viewing_date", col("timestamp").cast("date")) \
                     .withColumn("duration_seconds", col("duration_seconds").cast("long"))

    subscriptions_df = subscriptions_df.withColumn("user_id", col("user_id").cast("integer")) \
                                       .withColumn("start_date", col("start_date").cast("date"))

    campaigns_df = campaigns_df.withColumn("start_date", col("start_date").cast("date")) \
                               .withColumn("end_date", expr("date_add(start_date, 30)")) # Campagne active pendant 30 jours

    # Dédoublonnage
    logs_df = logs_df.dropDuplicates(['user_id', 'content_id', 'timestamp'])
    logging.info("Conversion des types et dédoublonnage effectués.")

    # Transformation 2 : Enrichissement par jointure
    enriched_logs_df = logs_df.join(subscriptions_df, on="user_id", how="left")

    # Jointure avec les campagnes : un log est associé si sa date est dans la fenêtre de la campagne
    enriched_df = enriched_logs_df.join(
        campaigns_df,
        (enriched_logs_df.viewing_date >= campaigns_df.start_date) & (enriched_logs_df.viewing_date <= campaigns_df.end_date),
        "left"
    ).select(
        enriched_logs_df["*"],
        campaigns_df["campaign_id"],
        campaigns_df["campaign_name"]
    )
    logging.info("Jointure des logs, abonnements et campagnes terminée.")

    # Transformation 3 : Agrégation
    daily_watch_time_df = enriched_df.groupBy("user_id", "viewing_date", "country", "subscription_type", "campaign_id", "campaign_name") \
                                     .agg(sum("duration_seconds").alias("total_watch_time_seconds"))
    logging.info("Calcul du temps de visionnage quotidien par utilisateur terminé.")

    # Transformation 4 : Fonction de Fenêtrage (Window Function) - CORRIGÉE
    # Classement quotidien des utilisateurs par temps de visionnage dans chaque pays
    window_spec = Window.partitionBy("viewing_date", "country").orderBy(desc("total_watch_time_seconds"))
    ranked_user_df = daily_watch_time_df.withColumn("daily_rank_in_country", dense_rank().over(window_spec))
    logging.info("Classement quotidien des utilisateurs par pays effectué.")

    # --- 3. Écriture des Données Nettoyées ---
    logging.info("Début de l'écriture des données nettoyées au format Parquet...")
    try:
        ranked_user_df.write.mode("overwrite").partitionBy("country").parquet(f"{clean_data_path}/user_engagement_daily")
        logging.info(f"Écriture des données nettoyées terminée avec succès dans {clean_data_path}/user_engagement_daily")
    except Exception as e:
        logging.error(f"Erreur lors de l'écriture des données nettoyées : {e}")

def main():
    """
    Fonction principale pour initialiser Spark et lancer le job de transformation.
    """
    spark = SparkSession.builder \
        .appName("MediaStreamEurope_ETL") \
        .master("local[*]") \
        .config("spark.sql.session.timeZone", "UTC") \
        .getOrCreate()

    raw_data_path = "data/raw"
    clean_data_path = "data/clean"

    logging.info("Démarrage du job Spark.")
    process_data(spark, raw_data_path, clean_data_path)
    logging.info("Job Spark terminé.")

    spark.stop()

if __name__ == "__main__":
    main()
