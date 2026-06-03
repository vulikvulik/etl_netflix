"""
ETL Pipeline вЂ” Netflix Movies and TV Shows
Extract в†’ Transform в†’ Load
"""

import pandas as pd
import sqlite3
import logging
import os
import sys
sys.stdout.reconfigure(encoding='utf-8')
from datetime import datetime

os.makedirs("logs", exist_ok=True)
os.makedirs("output", exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(f"logs/etl_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)



def extract(filepath: str) -> pd.DataFrame:
    """Р§РёС‚Р°РµРј CSV СЃ РёСЃС…РѕРґРЅС‹РјРё РґР°РЅРЅС‹РјРё."""
    logger.info(f"[EXTRACT] Р§РёС‚Р°РµРј С„Р°Р№Р»: {filepath}")

    try:
        df = pd.read_csv(filepath)
        logger.info(f"[EXTRACT] Р—Р°РіСЂСѓР¶РµРЅРѕ СЃС‚СЂРѕРє: {len(df)}, РєРѕР»РѕРЅРѕРє: {len(df.columns)}")
        logger.info(f"[EXTRACT] РљРѕР»РѕРЅРєРё: {list(df.columns)}")
        return df
    except FileNotFoundError:
        logger.error(f"[EXTRACT] Р¤Р°Р№Р» РЅРµ РЅР°Р№РґРµРЅ: {filepath}")
        raise
    except Exception as e:
        logger.error(f"[EXTRACT] РћС€РёР±РєР° РїСЂРё С‡С‚РµРЅРёРё: {e}")
        raise


def transform(df: pd.DataFrame) -> pd.DataFrame:
    """РћС‡РёСЃС‚РєР° Рё РїСЂРµРѕР±СЂР°Р·РѕРІР°РЅРёРµ РґР°РЅРЅС‹С…."""
    logger.info("[TRANSFORM] РќР°С‡Р°Р»Рѕ С‚СЂР°РЅСЃС„РѕСЂРјР°С†РёРё")

    initial_rows = len(df)

    # 1. РЈРґР°Р»РµРЅРёРµ РґСѓР±Р»РёРєР°С‚РѕРІ
    df = df.drop_duplicates()
    logger.info(f"[TRANSFORM] РЈРґР°Р»РµРЅРѕ РґСѓР±Р»РёРєР°С‚РѕРІ: {initial_rows - len(df)}")

    # 2. РџСЂРѕРїСѓС‰РµРЅРЅС‹Рµ Р·РЅР°С‡РµРЅРёСЏ
    missing_before = df.isnull().sum().sum()
    logger.info(f"[TRANSFORM] РџСЂРѕРїСѓС‰РµРЅРЅС‹С… Р·РЅР°С‡РµРЅРёР№ РґРѕ РѕС‡РёСЃС‚РєРё: {missing_before}")

    # Р—Р°РїРѕР»РЅСЏРµРј РїСЂРѕРїСѓСЃРєРё РІ С‚РµРєСЃС‚РѕРІС‹С… РєРѕР»РѕРЅРєР°С…
    df["director"] = df["director"].fillna("Unknown")
    df["cast"] = df["cast"].fillna("Unknown")
    df["country"] = df["country"].fillna("Unknown")
    df["rating"] = df["rating"].fillna("Not Rated")

    # РЈРґР°Р»СЏРµРј СЃС‚СЂРѕРєРё РіРґРµ РЅРµС‚ РґР°С‚С‹ РёР»Рё РѕРїРёСЃР°РЅРёСЏ
    df = df.dropna(subset=["date_added", "description"])

    missing_after = df.isnull().sum().sum()
    logger.info(f"[TRANSFORM] РџСЂРѕРїСѓС‰РµРЅРЅС‹С… Р·РЅР°С‡РµРЅРёР№ РїРѕСЃР»Рµ РѕС‡РёСЃС‚РєРё: {missing_after}")

    # 3. РљРѕРЅРІРµСЂС‚РёСЂСѓРµРј date_added РёР· С‚РµРєСЃС‚Р° РІ РґР°С‚Сѓ
    df["date_added"] = pd.to_datetime(df["date_added"].str.strip(), format="%B %d, %Y", errors="coerce")
    df["year_added"] = df["date_added"].dt.year.astype("Int64")
    df["month_added"] = df["date_added"].dt.month.astype("Int64")
    logger.info("[TRANSFORM] РљРѕР»РѕРЅРєР° date_added РєРѕРЅРІРµСЂС‚РёСЂРѕРІР°РЅР° РІ РґР°С‚Сѓ")

    # 4. Р Р°Р·РґРµР»СЏРµРј duration РЅР° С‡РёСЃР»Рѕ Рё РµРґРёРЅРёС†Сѓ РёР·РјРµСЂРµРЅРёСЏ
    df["duration_value"] = df["duration"].str.extract(r"(\d+)").astype(float)
    df["duration_unit"] = df["duration"].str.extract(r"([a-zA-Z]+)")
    logger.info("[TRANSFORM] РљРѕР»РѕРЅРєР° duration СЂР°Р·РґРµР»РµРЅР° РЅР° duration_value Рё duration_unit")

    # 5. РџРµСЂРІРёС‡РЅС‹Р№ Р¶Р°РЅСЂ вЂ” Р±РµСЂС‘Рј РїРµСЂРІС‹Р№ РёР· listed_in
    df["primary_genre"] = df["listed_in"].str.split(",").str[0].str.strip()
    logger.info("[TRANSFORM] Р”РѕР±Р°РІР»РµРЅР° РєРѕР»РѕРЅРєР° primary_genre")

    # 6. РљР°С‚РµРіРѕСЂРёСЏ РєРѕРЅС‚РµРЅС‚Р°
    df["content_type"] = df["type"].map({"Movie": "film", "TV Show": "series"})
    logger.info("[TRANSFORM] Р”РѕР±Р°РІР»РµРЅР° РєРѕР»РѕРЅРєР° content_type")

    # 7. РЈР±РёСЂР°РµРј Р»РёС€РЅРёРµ РїСЂРѕР±РµР»С‹ РІ СЃС‚СЂРѕРєРѕРІС‹С… РєРѕР»РѕРЅРєР°С…
    str_cols = df.select_dtypes(include="object").columns
    df[str_cols] = df[str_cols].apply(lambda x: x.str.strip())

    logger.info(f"[TRANSFORM] РС‚РѕРіРѕ СЃС‚СЂРѕРє РїРѕСЃР»Рµ С‚СЂР°РЅСЃС„РѕСЂРјР°С†РёРё: {len(df)}")
    return df


def load(df: pd.DataFrame, db_path: str = "output/netflix.db", csv_path: str = "output/processed.csv"):
    """Р—Р°РіСЂСѓР¶Р°РµРј РґР°РЅРЅС‹Рµ РІ SQLite Рё СЃРѕС…СЂР°РЅСЏРµРј CSV."""

    # РЎРѕС…СЂР°РЅРµРЅРёРµ РІ CSV
    logger.info(f"[LOAD] РЎРѕС…СЂР°РЅСЏРµРј CSV: {csv_path}")
    try:
        df.to_csv(csv_path, index=False)
        logger.info(f"[LOAD] CSV СЃРѕС…СЂР°РЅС‘РЅ. РЎС‚СЂРѕРє: {len(df)}")
    except Exception as e:
        logger.error(f"[LOAD] РћС€РёР±РєР° СЃРѕС…СЂР°РЅРµРЅРёСЏ CSV: {e}")
        raise

    # РЎРѕС…СЂР°РЅРµРЅРёРµ РІ SQLite
    logger.info(f"[LOAD] Р—Р°РіСЂСѓР¶Р°РµРј РІ SQLite: {db_path}")
    try:
        conn = sqlite3.connect(db_path)
        df.to_sql("netflix", conn, if_exists="replace", index=False)

        # РџСЂРѕРІРµСЂРєР°
        result = conn.execute("SELECT COUNT(*) FROM netflix").fetchone()
        logger.info(f"[LOAD] Р—Р°РїРёСЃРµР№ РІ Р‘Р”: {result[0]}")

        # РђРЅР°Р»РёС‚РёРєР° вЂ” С‚РѕРї Р¶Р°РЅСЂС‹
        query1 = """
            SELECT primary_genre, COUNT(*) as count
            FROM netflix
            GROUP BY primary_genre
            ORDER BY count DESC
            LIMIT 10
        """
        genres = pd.read_sql(query1, conn)
        logger.info(f"[LOAD] РўРѕРї Р¶Р°РЅСЂС‹:\n{genres.to_string(index=False)}")

        # РђРЅР°Р»РёС‚РёРєР° вЂ” С„РёР»СЊРјС‹ vs СЃРµСЂРёР°Р»С‹
        query2 = """
            SELECT content_type, COUNT(*) as count
            FROM netflix
            GROUP BY content_type
        """
        types = pd.read_sql(query2, conn)
        logger.info(f"[LOAD] Р¤РёР»СЊРјС‹ vs РЎРµСЂРёР°Р»С‹:\n{types.to_string(index=False)}")

        conn.close()
        logger.info(f"[LOAD] SQLite Р‘Р” СЃРѕС…СЂР°РЅРµРЅР°: {db_path}")

    except Exception as e:
        logger.error(f"[LOAD] РћС€РёР±РєР° Р·Р°РіСЂСѓР·РєРё РІ SQLite: {e}")
        raise


def run_pipeline(source: str = "data/netflix_titles.csv"):
    logger.info("=" * 50)
    logger.info("ETL PIPELINE STARTED")
    logger.info("=" * 50)

    try:
        df_raw = extract(source)
        df_clean = transform(df_raw)
        load(df_clean)

        logger.info("=" * 50)
        logger.info("ETL PIPELINE COMPLETED SUCCESSFULLY")
        logger.info("=" * 50)

    except Exception as e:
        logger.error(f"PIPELINE FAILED: {e}")
        raise


if __name__ == "__main__":
    run_pipeline()