"""
Game Summary - Betting Lines Processor
=======================================

This module processes betting lines data stored in the gamesummary table,
extracting and calculating various betting-related fields from the vegas_line.

Processing Steps:
    1. Extract numeric spread from vegas_line (e.g., "Kansas City Chiefs -3.5" -> -3.5)
    2. Identify the spread favorite team and map to teamid
    3. Determine which team covered the spread after the game
    4. Calculate over/under results based on total points scored

Spread Coverage Logic:
    - If favorite wins by more than spread: Favorite covers
    - If favorite wins by exactly spread: Push
    - If favorite wins by less than spread: Underdog covers
    - "Pick" games are evaluated straight up (no spread)

Over/Under Results:
    - Over: Total points > over_under line
    - Under: Total points < over_under line
    - Push: Total points = over_under line

Usage:
    # Run as Prefect flow
    sql_update_flow()

Note:
    Handles special cases like "Pick" games and historical team names
    (Washington Redskins, Washington Football Team -> Washington Commanders)
"""

from prefect import task, flow
import psycopg2
from contextlib import closing
from Utilities.db_utilis import DB_PARAMS

# Database configuration
DB_CONFIG = DB_PARAMS

# Task to execute SQL updates
@task
def run_sql_updates():
    # Extracts spread, favorite team from vegas_line, and determines which team covered
    updates = [
        # Extract the spread from vegas_line
        """
        UPDATE stats.gamesummary
        SET spread = CASE 
                        WHEN vegas_line = 'Pick' THEN 0
                        ELSE SUBSTRING(vegas_line FROM '.*?([-+]?\d+(\.\d+)?)$')::NUMERIC
                    END
        WHERE vegas_line IS NOT NULL;
        """,
        
        # Extract the spread favorite team from vegas_line
        """
        UPDATE stats.gamesummary AS gs
        SET spreadfavoriteteam = 
          CASE
            WHEN gs.vegas_line = 'Pick' THEN 'Pick'
            WHEN SUBSTRING(gs.vegas_line FROM '^(.*) -[-+]?\d+(\.\d+)?$') IN ('Washington Redskins', 'Washington Football Team')
                 THEN (SELECT teamid FROM stats.nflteams WHERE teamname = 'Washington Commanders')
            ELSE (
              SELECT teamid
              FROM stats.nflteams AS nt
              WHERE SUBSTRING(gs.vegas_line FROM '^(.*) -[-+]?\d+(\.\d+)?$') = nt.teamname
            )
          END
        WHERE vegas_line IS NOT NULL;
        """,
        
        # Determine which team covered the spread
        """
        UPDATE stats.gamesummary AS gs
        SET spreadteamcovered = 
            CASE
                -- If vegas_line is 'Pick', determine winner straight up
                WHEN gs.vegas_line = 'Pick' THEN 
                    CASE 
                        WHEN gs.awayscore > gs.homescore THEN gs.awayteamid
                        WHEN gs.homescore > gs.awayscore THEN gs.hometeamid
                        ELSE 'Push'
                    END
                
                -- If the favorite is the away team
                WHEN gs.spreadfavoriteteam = gs.awayteamid THEN
                    CASE
                        WHEN (gs.awayscore - gs.spread) > gs.homescore THEN gs.awayteamid
                        WHEN (gs.awayscore - gs.spread) = gs.homescore THEN 'Push'
                        ELSE gs.hometeamid
                    END
                
                -- If the favorite is the home team
                WHEN gs.spreadfavoriteteam = gs.hometeamid THEN
                    CASE
                        WHEN (gs.homescore - gs.spread) > gs.awayscore THEN gs.hometeamid
                        WHEN (gs.homescore - gs.spread) = gs.awayscore THEN 'Push'
                        ELSE gs.awayteamid
                    END
                
                -- Default: No team covered
                ELSE NULL
            END
        WHERE vegas_line IS NOT NULL 
          AND awayscore IS NOT NULL 
          AND homescore IS NOT NULL 
          AND spread IS NOT NULL;
        """,
        
        # Determine the over/under results
        """
        UPDATE stats.gamesummary
        SET overunderresults = 
            CASE
                WHEN (awayscore + homescore) > over_under THEN 'Over'
                WHEN (awayscore + homescore) < over_under THEN 'Under'
                WHEN (awayscore + homescore) = over_under THEN 'Push'
                ELSE NULL
            END
        WHERE over_under IS NOT NULL 
          AND awayscore IS NOT NULL 
          AND homescore IS NOT NULL;
        """
    ]

    # Connect to the database and execute updates
    try:
        with closing(psycopg2.connect(**DB_CONFIG)) as conn:
            with conn.cursor() as cursor:
                for i, query in enumerate(updates, 1):
                    print(f"Executing update {i}...")
                    cursor.execute(query)
                    print(f"Update {i} completed. Rows affected: {cursor.rowcount}")
                conn.commit()
                print("All updates committed successfully!")
    except Exception as e:
        print(f"Error executing SQL updates: {e}")
        raise

# Prefect flow
@flow(name="Run SQL Updates")
def sql_update_flow():
    run_sql_updates()

# Run the flow
if __name__ == "__main__":
    sql_update_flow()