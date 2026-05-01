from pymongo import MongoClient
import psycopg2
from datetime import datetime, timedelta
from psycopg2.extras import execute_batch
     

def etl_mongo_to_postgres(execution_date, **context):
    # --- Connexion MongoDB ---
    # --- Connexion MongoDB Atlas ---
    mongo_uri = "mongodb+srv://ADMIN_BLENT:blent@clusterblent.0xogrhl.mongodb.net/?appName=ClusterBlent"
    mongo_client = MongoClient(mongo_uri)

    mongo_db = mongo_client["videogames"]
    collection_video_game = mongo_db["video_game"]

    # --- Connexion PostgreSQL ---
    pg_conn = psycopg2.connect(
        dbname="BLENT_PROJECT_1",
        user="postgres",
        password="Admin",
        host="192.168.1.14",
        port="5432"
    )
    pg_cursor = pg_conn.cursor()

    # --- Calcul date (10 ans) ---
    #ten_years_ago = int((datetime.now() - timedelta(days=10*365)).timestamp())
    ten_years_ago = int((execution_date - timedelta(days=10*365)).timestamp())

    # --- Fonction pour ajuster la date à partir de laquelle on veut l'écart ---
    

    # --- Pipeline Mongo ---
    pipeline = [
        {
            "$match": {
                "unixReviewTime": {"$gte": ten_years_ago}
            }
        },
        {
            "$group": {
                "_id": "$asin",
                "asin": {"$max": "$asin"},
                "note_avg": {
                    "$avg": {
                        "$convert": {
                            "input": "$overall",
                            "to": "double",
                            "onError": 0,
                            "onNull": 0
                        }
                    }
                },
                "user_count": {"$sum": 1},
                "reviewTime_min": {"$min": "$unixReviewTime"},
                "reviewTime_max": {"$max": "$unixReviewTime"}
            }
        },
        {
            "$sort": {"note_avg": -1}
        }
    ]

    # --- Exécution ---
    results = collection_video_game.aggregate(pipeline)

    # --- Insertion PostgreSQL ---
    insert_query = """
    INSERT INTO dwh_video_game (asin, note_avg, user_count, review_time_min, review_time_max,date_creation)
    VALUES (%s, %s, %s, %s, %s,%s)
    ON CONFLICT (asin) DO UPDATE SET
        note_avg = EXCLUDED.note_avg,
        user_count = EXCLUDED.user_count,
        review_time_min = EXCLUDED.review_time_min,
        review_time_max = EXCLUDED.review_time_max,
        date_creation = EXCLUDED.date_creation;
    """

    data = [
        (
            doc.get("asin"),
            doc.get("note_avg"),
            doc.get("user_count"),
            datetime.fromtimestamp(doc.get("reviewTime_min")).date(),
            datetime.fromtimestamp(doc.get("reviewTime_max")).date(),
            datetime.now()
        )
        for doc in results
    ]

    execute_batch(pg_cursor, insert_query, data)

    # --- Commit & fermeture ---
    pg_conn.commit()
    pg_cursor.close()
    pg_conn.close()
    mongo_client.close()

    print("Données insérées avec succès")


# =========================
# LOCAL TEST (HORS AIRFLOW)
# =========================
if __name__ == "__main__":
    print("TEST MODE (LOCAL EXECUTION)")

    # Choix de la date
    test_date = datetime(2026, 1, 1)

    etl_mongo_to_postgres(test_date)