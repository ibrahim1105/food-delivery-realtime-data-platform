import os

from sqlalchemy import create_engine


def get_postgres_url():
    """
    Build PostgreSQL connection URL from environment variables.

    Local Mac connection:
        localhost:5434

    Docker internal connection later:
        postgres:5432
    """

    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5434")
    database = os.getenv("POSTGRES_DB", "food_delivery")
    user = os.getenv("POSTGRES_USER", "postgres")
    password = os.getenv("POSTGRES_PASSWORD", "postgres")

    return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}"


def create_postgres_engine():
    """
    Create SQLAlchemy PostgreSQL engine.
    """

    return create_engine(get_postgres_url())