"""
Database Utilities Module for NFL Model ETL
============================================

This module provides database connection and query execution utilities for
connecting to the Supabase PostgreSQL database used in the NFL Model ETL pipeline.

Features:
    - Database connection management using SQLAlchemy
    - Query execution with results returned as pandas DataFrames
    - Centralized database configuration parameters

Usage:
    from Utilities.db_utilis import get_connection, execute_query, DB_PARAMS
    
    # Get database engine
    engine = get_connection()
    
    # Execute a query
    df = execute_query("SELECT * FROM stats.gamesummary LIMIT 10")

Dependencies:
    - psycopg2: PostgreSQL adapter for Python
    - sqlalchemy: SQL toolkit and ORM
    - pandas: Data manipulation library
"""

import os

import psycopg2
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
import pandas as pd

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

DATABASE_URL = os.environ.get("DATABASE_URL")
if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL environment variable is not set (see .env.example)")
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