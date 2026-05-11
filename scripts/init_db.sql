-- Runs automatically on first PostgreSQL start.
-- Creates the Airflow metadata database and the raw/staging/marts schemas
-- inside the main ebury_db database.

-- Schemas in ebury_db (already the active database from POSTGRES_DB env var)
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

-- Airflow needs its own database to store DAG runs, task states and logs
CREATE DATABASE airflow_db;
