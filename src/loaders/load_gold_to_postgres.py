import os
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text


BASE_DIR = Path(__file__).resolve().parents[2]
GOLD_BASE_PATH = BASE_DIR / "data_lake" / "gold"


GOLD_DATASETS = {
    "order_summary": "order_summary",
    "payment_summary": "payment_summary",
    "customer_funnel_summary": "customer_funnel_summary",
    "rider_performance_summary": "rider_performance_summary",
    "restaurant_order_summary": "restaurant_order_summary",
    "restaurant_decision_summary": "restaurant_decision_summary",
}


def get_postgres_url():
    """
    Build PostgreSQL connection URL.
    """

    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5434")
    database = os.getenv("POSTGRES_DB", "food_delivery")
    user = os.getenv("POSTGRES_USER", "postgres")
    password = os.getenv("POSTGRES_PASSWORD", "postgres")

    return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"


def create_postgres_engine():
    """
    Create PostgreSQL engine.
    """

    return create_engine(get_postgres_url())


def ensure_gold_schema_exists(engine):
    """
    Create gold schema if it does not exist.
    """

    with engine.begin() as connection:
        connection.execute(text("CREATE SCHEMA IF NOT EXISTS gold;"))


def read_gold_parquet_dataset(dataset_folder_name):
    """
    Read one Gold Parquet dataset into pandas DataFrame.
    """

    dataset_path = GOLD_BASE_PATH / dataset_folder_name

    if not dataset_path.exists():
        print(f"Skipping {dataset_folder_name}: path does not exist.")
        return None

    parquet_files = list(dataset_path.rglob("*.parquet"))

    if not parquet_files:
        print(f"Skipping {dataset_folder_name}: no parquet files found.")
        return None

    dataframe_list = []

    for parquet_file in parquet_files:
        dataframe_list.append(pd.read_parquet(parquet_file))

    combined_df = pd.concat(dataframe_list, ignore_index=True)

    return combined_df


def load_dataframe_to_postgres(engine, dataframe, table_name):
    """
    Load pandas DataFrame into PostgreSQL gold schema.
    """

    if dataframe is None or dataframe.empty:
        print(f"Skipping {table_name}: dataframe is empty.")
        return

    dataframe.to_sql(
        name=table_name,
        con=engine,
        schema="gold",
        if_exists="replace",
        index=False,
        method="multi",
    )

    print(f"Loaded {len(dataframe):,} rows into gold.{table_name}")


def load_all_gold_outputs_to_postgres():
    """
    Load all Gold Parquet datasets into PostgreSQL.
    """

    print("Starting Gold to PostgreSQL load...")
    print(f"Reading Gold datasets from: {GOLD_BASE_PATH}")

    engine = create_postgres_engine()
    ensure_gold_schema_exists(engine)

    for dataset_folder_name, postgres_table_name in GOLD_DATASETS.items():
        print(f"Processing Gold dataset: {dataset_folder_name}")

        df = read_gold_parquet_dataset(dataset_folder_name)

        load_dataframe_to_postgres(
            engine=engine,
            dataframe=df,
            table_name=postgres_table_name,
        )

    print("Gold to PostgreSQL load completed.")


if __name__ == "__main__":
    load_all_gold_outputs_to_postgres()