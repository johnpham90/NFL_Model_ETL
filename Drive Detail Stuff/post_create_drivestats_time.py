"""
Drive Stats - Time End Calculator
===================================

This module calculates the end time and end quarter for drives in the
drivestats table based on start time and total time of possession.

Calculation Logic:
    1. Parse time_start as MM:SS to seconds
    2. Parse time_total (possession time) to seconds
    3. Calculate time_end by subtracting from start
    4. Handle quarter spanning (Q1->Q2, Q3->Q4 only)
    5. Apply era-specific overtime rules

Quarter Spanning Rules:
    - Q1 can span into Q2 (same half)
    - Q2 cannot span into Q3 (halftime break)
    - Q3 can span into Q4 (same half)
    - Q4 cannot span into OT (different period)
    - OT periods are self-contained

Overtime Duration:
    - Pre-2017: 15 minutes (900 seconds)
    - 2017+ Regular Season: 10 minutes (600 seconds)
    - 2017+ Playoffs: 15 minutes (900 seconds)

Output Fields:
    - time_end: MM:SS format remaining in quarter/period
    - end_quarter: Quarter number where drive ended (1-6)

Usage:
    # Run SQL update for specific game
    python post_create_drivestats_time.py

Note:
    Modular SQL can be adjusted for different games by changing
    the WHERE clause gamesummaryid filter.
"""

import sys
from sqlalchemy import text

# Add parent directory to path for imports
sys.path.append("c:/NFL Predictive Model/ETL/NFL_Model_ETL/")
from Utilities.db_utilis import get_connection

# Connect to the database
engine = get_connection()
if engine is None:
    raise Exception("Failed to connect to the database.")

# The SQL update script
update_sql = text("""
WITH time_calculations AS (
    SELECT 
        drivestatsid,
        gamesummaryid,
        teamid,
        is_home,
        drive_num,
        quarter,
        time_start,
        time_total,
        season,
        week,
        (CAST(SPLIT_PART(time_start, ':', 1) AS INT) * 60 + CAST(SPLIT_PART(time_start, ':', 2) AS INT)) AS time_start_seconds,
        (CAST(SPLIT_PART(time_total, ':', 1) AS INT) * 60 + CAST(SPLIT_PART(time_total, ':', 2) AS INT)) AS time_total_seconds,
        -- Set max time based on quarter - only Q1→Q2 and Q3→Q4 can span
        CASE 
            -- Overtime periods (Quarter 5+) - each period is self-contained
            WHEN quarter >= 5 AND season >= 2017 AND week > 18 THEN 900  -- Playoff OT: 15 minutes
            WHEN quarter >= 5 AND season >= 2017 THEN 600               -- Regular season OT 2017+: 10 minutes  
            WHEN quarter >= 5 AND season <= 2016 THEN 900               -- Pre-2017 OT: 15 minutes
            -- Regular quarters: Q1 and Q3 can span into next quarter, Q2 and Q4 cannot
            WHEN quarter = 1 THEN 1800  -- Q1 can span into Q2 (30 minutes total)
            WHEN quarter = 2 THEN 900   -- Q2 cannot span into Q3 (halftime)
            WHEN quarter = 3 THEN 1800  -- Q3 can span into Q4 (30 minutes total)
            WHEN quarter = 4 THEN 900   -- Q4 cannot span into Q5 (overtime reset)
            ELSE 900
        END AS max_time_seconds
    FROM stats.drivestats
    WHERE gamesummaryid = 'gs-202301ARIWAS'
),
calculated_time_end AS (
    SELECT 
        tc.drivestatsid,
        tc.time_total_seconds,
        tc.time_start_seconds,
        tc.max_time_seconds,
        tc.quarter,
        CASE 
            WHEN tc.time_total_seconds <= tc.time_start_seconds THEN 
                tc.time_start_seconds - tc.time_total_seconds
            ELSE
                tc.max_time_seconds - (tc.time_total_seconds - tc.time_start_seconds)
        END AS time_end_seconds,
        CASE 
            WHEN tc.time_total_seconds <= tc.time_start_seconds THEN 
                FLOOR((tc.time_start_seconds - tc.time_total_seconds) / 60) || ':' ||
                LPAD(((tc.time_start_seconds - tc.time_total_seconds) % 60)::TEXT, 2, '0')
            ELSE
                FLOOR((tc.max_time_seconds - (tc.time_total_seconds - tc.time_start_seconds)) / 60) || ':' ||
                LPAD(((tc.max_time_seconds - (tc.time_total_seconds - tc.time_start_seconds)) % 60)::TEXT, 2, '0')
        END AS time_end,
        CASE 
            WHEN tc.time_total_seconds <= tc.time_start_seconds THEN 
                tc.quarter  -- Stays in same quarter
            ELSE
                -- Only Q1 and Q3 can span to the next quarter
                CASE 
                    WHEN tc.quarter = 1 AND (tc.time_total_seconds - tc.time_start_seconds) >= 900 THEN 2  -- Q1 → Q2
                    WHEN tc.quarter = 3 AND (tc.time_total_seconds - tc.time_start_seconds) >= 900 THEN 4  -- Q3 → Q4
                    ELSE tc.quarter  -- All other quarters stay within themselves
                END
        END AS end_quarter
    FROM time_calculations tc
)
UPDATE stats.drivestats ds
SET 
    time_end = cte.time_end,
    end_quarter = cte.end_quarter
FROM calculated_time_end cte
WHERE ds.drivestatsid = cte.drivestatsid;
""")

# Run the SQL update
with engine.begin() as conn:
    result = conn.execute(update_sql)
    print("DriveStats table updated successfully.")