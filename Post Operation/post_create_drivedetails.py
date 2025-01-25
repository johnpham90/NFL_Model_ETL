import psycopg2
from sqlalchemy import create_engine
import pandas as pd
import sys
sys.path.append("c:/NFL Predictive Model/ETL/NFL_Model_ETL/")
from Utilities.db_utilis import get_connection, execute_query

# run sql statement and get the output
query = """ 
SELECT * 
FROM stats.drivedetails 
WHERE play_type IS NULL 
  AND time IS NOT NULL 
  AND detail NOT LIKE '%%Timeout%%'
  AND detail NOT LIKE '%%spike%%'
  AND detail NOT LIKE '%%onside%%'
  AND detail NOT LIKE '%%--%%'
"""

tables_df = execute_query(query)

# pass output into function to process 


#process output












