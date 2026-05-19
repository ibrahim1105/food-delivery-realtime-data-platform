#!/bin/bash
set -e

echo "Creating PostgreSQL schemas for Food Delivery Real-Time Data Platform..."

docker exec -i food_delivery_postgres psql \
  -U postgres \
  -d food_delivery < sql/create_postgres_schemas.sql

echo "PostgreSQL schemas created successfully."
