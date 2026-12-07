import logging
import pandas as pd
from pymongo import MongoClient, UpdateOne
from prefect import get_run_logger


def get_logger_safe():
    """Menggunakan Prefect logger saat dijalankan dalam flow, atau logging standar saat dites mandiri."""
    try:
        return get_run_logger()
    except Exception:
        logging.basicConfig(level=logging.INFO)
        return logging.getLogger("load_mongodb")


def load_data(
    data: pd.DataFrame | str = "data/processed/processed_weather.csv",
    mongo_uri: str = "mongodb://localhost:27017/",
    db_name: str = "weather_pipeline_db",
    collection_name: str = "weather_processed",
) -> int:
    """
    Memuat data cuaca hasil transformasi ke MongoDB lokal dengan strategi Bulk Upsert
    (anti-duplikasi) berdasarkan kunci unik: Location + Date + Time_Block.
    Menerima input berupa pd.DataFrame (dari Prefect Flow) atau path file CSV (str).
    Mengembalikan jumlah dokumen yang diproses (int).
    """
    logger = get_logger_safe()
    client = None

    try:
        # Mendukung input DataFrame (dari weather_pipeline.py) maupun path CSV (testing mandiri)
        if isinstance(data, pd.DataFrame):
            df = data.copy()
            logger.info(f"Menerima DataFrame dengan {len(df):,} baris untuk dimuat ke MongoDB...")
        else:
            logger.info(f"Membaca dataset bersih dari file: {data}")
            df = pd.read_csv(data)

        if df.empty:
            logger.warning("Dataset kosong! Tidak ada data yang dimuat ke MongoDB.")
            return 0

        # memastikan kolom Date bertipe string (YYYY-MM-DD) agar kompatibel dengan BSON MongoDB
        if "Date" in df.columns:
            df["Date"] = df["Date"].astype(str)

        records = df.to_dict(orient="records")

        # Koneksi ke MongoDB lokal
        logger.info(f"Menghubungkan ke MongoDB lokal ({mongo_uri})...")
        client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
        client.admin.command("ping")

        db = client[db_name]
        collection = db[collection_name]

        # Compound Unique Index untuk menjamin integritas & mencegah duplikasi
        collection.create_index(
            [("Location", 1), ("Date", 1), ("Time_Block", 1)],
            unique=True
        )

        
        operations = []
        for record in records:
            filter_key = {
                "Location": record.get("Location"),
                "Date": record.get("Date"),
                "Time_Block": record.get("Time_Block"),
            }
            operations.append(
                UpdateOne(filter_key, {"$set": record}, upsert=True)
            )

        total_processed = 0
        if operations:
            logger.info(
                f"Menjalankan Bulk Upsert untuk {len(operations):,} dokumen "
                f"ke '{db_name}.{collection_name}'..."
            )
            result = collection.bulk_write(operations)
            total_processed = len(operations)
            logger.info(
                f"Load selesai! Total diproses: {total_processed:,} | "
                f"Matched: {result.matched_count:,}, "
                f"Modified: {result.modified_count:,}, "
                f"Upserted (Baru): {result.upserted_count:,}"
            )

        return total_processed

    except Exception as e:
        logger.error(f"Gagal melakukan Load ke MongoDB: {e}")
        raise e

    finally:
        if client:
            client.close()
            logger.info("Koneksi MongoDB ditutup.")


if __name__ == "__main__":
    load_data()