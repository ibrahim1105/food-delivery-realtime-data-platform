from pathlib import Path
import random

import pandas as pd
from faker import Faker


fake = Faker()

BASE_DIR = Path(__file__).resolve().parents[2]
REFERENCE_DATA_DIR = BASE_DIR / "data" / "reference"


CITIES_AND_AREAS = {
    "Dubai": [
        "Dubai Marina",
        "Jumeirah",
        "Business Bay",
        "Deira",
        "Bur Dubai",
        "Downtown Dubai",
        "Al Barsha",
        "JLT",
        "Mirdif",
        "Dubai Silicon Oasis",
    ],
    "Sharjah": [
        "Al Majaz",
        "Al Nahda",
        "Muwaileh",
        "Rolla",
        "Al Qasimia",
        "Al Taawun",
        "University City",
    ],
    "Abu Dhabi": [
        "Corniche",
        "Khalifa City",
        "Al Reem Island",
        "Mussafah",
        "Tourist Club Area",
        "Yas Island",
    ],
}

CUISINES = [
    "Indian",
    "Arabic",
    "Chinese",
    "Italian",
    "Burgers",
    "Pizza",
    "Healthy",
    "Desserts",
    "Thai",
    "Mexican",
    "Turkish",
    "Lebanese",
]

MENU_CATEGORIES = [
    "Starter",
    "Main Course",
    "Dessert",
    "Drink",
    "Side",
    "Combo",
    "Breakfast",
    "Snack",
]

VEHICLE_TYPES = [
    "bike",
    "scooter",
    "bicycle",
    "car",
]

CUSTOMER_SEGMENTS = [
    "new",
    "regular",
    "premium",
    "inactive",
]

RIDER_STATUSES = [
    "available",
    "assigned",
    "on_delivery",
    "offline",
]


def ensure_reference_directory_exists():
    """
    Create the reference data directory if it does not already exist.
    """

    REFERENCE_DATA_DIR.mkdir(parents=True, exist_ok=True)


def get_random_city_and_area():
    """
    Pick a random city and one valid area from that city.
    """

    city = random.choice(list(CITIES_AND_AREAS.keys()))
    area = random.choice(CITIES_AND_AREAS[city])

    return city, area


def generate_customers(number_of_customers=50000):
    """
    Generate synthetic customer reference data.
    """

    records = []

    for customer_number in range(1, number_of_customers + 1):
        city, area = get_random_city_and_area()

        records.append(
            {
                "customer_id": f"CUST{customer_number:06d}",
                "customer_name": fake.name(),
                "email": fake.unique.email(),
                "phone": fake.phone_number(),
                "city": city,
                "area": area,
                "signup_date": fake.date_between(
                    start_date="-3y",
                    end_date="today"
                ),
                "customer_segment": random.choice(CUSTOMER_SEGMENTS),
            }
        )

    return pd.DataFrame(records)


def generate_restaurants(number_of_restaurants=500):
    """
    Generate synthetic restaurant reference data.
    """

    records = []

    for restaurant_number in range(1, number_of_restaurants + 1):
        city, area = get_random_city_and_area()
        cuisine_type = random.choice(CUISINES)

        records.append(
            {
                "restaurant_id": f"REST{restaurant_number:05d}",
                "restaurant_name": f"{fake.company()} {cuisine_type}",
                "cuisine_type": cuisine_type,
                "city": city,
                "area": area,
                "rating": round(random.uniform(3.0, 5.0), 1),
                "average_prep_time_minutes": random.randint(10, 45),
                "is_active": random.choices(
                    [True, False],
                    weights=[90, 10],
                    k=1
                )[0],
            }
        )

    return pd.DataFrame(records)


def generate_menu_items(restaurants_df, min_items_per_restaurant=8, max_items_per_restaurant=15):
    """
    Generate menu items for each restaurant.
    """

    records = []
    menu_item_number = 1

    for _, restaurant in restaurants_df.iterrows():
        number_of_items = random.randint(
            min_items_per_restaurant,
            max_items_per_restaurant
        )

        for _ in range(number_of_items):
            category = random.choice(MENU_CATEGORIES)

            records.append(
                {
                    "menu_item_id": f"ITEM{menu_item_number:07d}",
                    "restaurant_id": restaurant["restaurant_id"],
                    "item_name": fake.word().title() + " " + category,
                    "category": category,
                    "price": round(random.uniform(8.0, 120.0), 2),
                    "is_available": random.choices(
                        [True, False],
                        weights=[95, 5],
                        k=1
                    )[0],
                }
            )

            menu_item_number += 1

    return pd.DataFrame(records)


def generate_riders(number_of_riders=1000):
    """
    Generate synthetic rider reference data.
    """

    records = []

    for rider_number in range(1, number_of_riders + 1):
        city, area = get_random_city_and_area()

        records.append(
            {
                "rider_id": f"RID{rider_number:06d}",
                "rider_name": fake.name(),
                "vehicle_type": random.choice(VEHICLE_TYPES),
                "city": city,
                "area": area,
                "status": random.choice(RIDER_STATUSES),
                "rating": round(random.uniform(3.0, 5.0), 1),
            }
        )

    return pd.DataFrame(records)


def write_dataframe_to_csv(df, file_name):
    """
    Write a DataFrame to the reference data directory.
    """

    output_path = REFERENCE_DATA_DIR / file_name
    df.to_csv(output_path, index=False)
    print(f"{file_name} created with {len(df):,} rows at {output_path}")


def generate_reference_data():
    """
    Generate all reference datasets for the food delivery platform.
    """

    print("Generating food delivery reference data...")

    ensure_reference_directory_exists()

    customers_df = generate_customers()
    restaurants_df = generate_restaurants()
    menu_items_df = generate_menu_items(restaurants_df)
    riders_df = generate_riders()

    write_dataframe_to_csv(customers_df, "customers.csv")
    write_dataframe_to_csv(restaurants_df, "restaurants.csv")
    write_dataframe_to_csv(menu_items_df, "menu_items.csv")
    write_dataframe_to_csv(riders_df, "riders.csv")

    print("Reference data generation completed successfully.")


if __name__ == "__main__":
    generate_reference_data()
