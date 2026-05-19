from pathlib import Path

import pandas as pd


BASE_DIR = Path(__file__).resolve().parents[2]
REFERENCE_DATA_DIR = BASE_DIR / "data" / "reference"


def load_customers():
    """
    Load customer reference data.
    """

    return pd.read_csv(REFERENCE_DATA_DIR / "customers.csv")


def load_restaurants():
    """
    Load restaurant reference data.
    """

    return pd.read_csv(REFERENCE_DATA_DIR / "restaurants.csv")


def load_menu_items():
    """
    Load menu item reference data.
    """

    return pd.read_csv(REFERENCE_DATA_DIR / "menu_items.csv")


def load_riders():
    """
    Load rider reference data.
    """

    return pd.read_csv(REFERENCE_DATA_DIR / "riders.csv")


def load_all_reference_data():
    """
    Load all reference datasets required by event producers.
    """

    return {
        "customers": load_customers(),
        "restaurants": load_restaurants(),
        "menu_items": load_menu_items(),
        "riders": load_riders(),
    }


if __name__ == "__main__":
    reference_data = load_all_reference_data()

    for dataset_name, dataframe in reference_data.items():
        print(f"{dataset_name}: {len(dataframe):,} rows")