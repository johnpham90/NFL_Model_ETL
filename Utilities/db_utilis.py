import psycopg2
from sqlalchemy import create_engine, text
import pandas as pd

def get_connection():
    """Create a connection to the Supabase database"""
    try:
        # Hardcoded database URL
        DATABASE_URL = "postgresql://postgres.dznwitnvhigmzjagvavn:Football1!@aws-0-us-west-1.pooler.supabase.com:6543/postgres"
        
        # Create SQLAlchemy engine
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