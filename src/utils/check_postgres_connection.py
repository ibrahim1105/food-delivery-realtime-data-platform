import os
from sqlalchemy import create_engine, text


def get_postgres_url():
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5434")
    database = os.getenv("POSTGRES_DB", "food_delivery")
    user = os.getenv("POSTGRES_USER", "postgres")
    password = os.getenv("POSTGRES_PASSWORD", "postgres")
    return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"


def check_postgres_connection():
    engine = create_engine(get_postgres_url())

    with engine.connect() as connection:
        database_name = connection.execute(text("SELECT current_database();")).scalar()
        current_user = connection.execute(text("SELECT current_user;")).scalar()
        schemas = connection.execute(
            text("""
                SELECT schema_name
                FROM information_schema.schemata
                WHERE schema_name IN ('reference','raw','staging','analytics','monitoring')
                ORDER BY schema_name;
            """)
        ).fetchall()

    print("PostgreSQL connection successful.")
    print(f"Database: {database_name}")
    print(f"User: {current_user}")
    print("Project schemas:")
    for schema in schemas:
        print(f"- {schema[0]}")


if __name__ == "__main__":
    check_postgres_connection()
