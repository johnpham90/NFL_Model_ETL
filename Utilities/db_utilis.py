import os

import psycopg2
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
import pandas as pd

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:Plusconsulting12!@db.dznwitnvhigmzjagvavn.supabase.co:5432/postgres",
)
_DATABASE = make_url(DATABASE_URL)
DB_PARAMS = {
    "host": _DATABASE.host,
    "port": _DATABASE.port or 5432,
    "database": _DATABASE.database,
    "user": _DATABASE.username,
    "password": _DATABASE.password,
}

def get_connection():
    """Create a connection to the Supabase database"""
    try:
        engine = create_engine(DATABASE_URL)
        print('Successfully connected to the database!')
        return engine
    except Exception as error:
        print(f'Error connecting to the database: {error}')
        return None

def execute_query(query, params=None):
    """Execute a query and return results as a pandas DataFrame"""
    try:
        engine = get_connection()
        if engine is None:
            return None
        
        # Use engine.connect() and wrap query with text()
        with engine.connect() as conn:
            df = pd.read_sql_query(text(query), conn, params=params)
        print("Query executed successfully.")
        return df
    except Exception as error:
        print(f'Error executing query: {error}')
        return None