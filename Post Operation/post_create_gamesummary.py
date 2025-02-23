from prefect import task, Flow
import psycopg2
from contextlib import closing

# Database connection settings
DB_CONFIG = {
    "host": "db.dznwitnvhigmzjagvavn.supabase.co",
    "database": "postgres",
    "user": "postgres",
    "password": "Football1!",
    "port": 5432 
}

# Task to execute SQL updates
@task
def run_sql_updates():
    # Extracts spread, and favorite team from vegas_line. Then determine which team covered.
    updates = [
        """
        
-- Extracts the spread from vegas_lin
UPDATE stats.gamesummary
SET spread = CASE 
                WHEN vegas_line = 'Pick' THEN 0
                ELSE SUBSTRING(vegas_line FROM '.*?([-+]?\d+(\.\d+)?)$')::NUMERIC
            END;

-- extracts the spread favorite team from vegas_line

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

  -- determine which team covered
UPDATE stats.gamesummary AS gs
SET spreadteamcovered = 
    CASE
        -- If vegas_line is 'Pick', set spreadteamcovered to 'Pick'
        WHEN gs.vegas_line = 'Pick' THEN 'Pick'
        
        -- If the favorite is the away team and they covered
        WHEN gs.spreadfavoriteteam = gs.awayteamid AND (gs.awayscore + gs.spread) > gs.homescore THEN gs.awayteamid
        
        -- If the favorite is the home team and they covered
        WHEN gs.spreadfavoriteteam = gs.hometeamid AND (gs.homescore + gs.spread) > gs.awayscore THEN gs.hometeamid
        
        -- If it's a push (adjusted favorite score equals the opposing team's score)
        WHEN gs.spreadfavoriteteam = gs.awayteamid AND (gs.awayscore + gs.spread) = gs.homescore THEN 'Push'
        WHEN gs.spreadfavoriteteam = gs.hometeamid AND (gs.homescore + gs.spread) = gs.awayscore THEN 'Push'
        
        -- If the non-favorite covered the spread
        WHEN gs.spreadfavoriteteam = gs.awayteamid AND (gs.awayscore + gs.spread) < gs.homescore THEN gs.hometeamid
        WHEN gs.spreadfavoriteteam = gs.hometeamid AND (gs.homescore + gs.spread) < gs.awayscore THEN gs.awayteamid
        
        -- Default: No team covered
        ELSE NULL
    END;


-- determine the over under results
UPDATE stats.gamesummary
SET overunderresults = 
    CASE
        WHEN (awayscore + homescore) > over_under THEN 'Over'
        WHEN (awayscore + homescore) < over_under THEN 'Under'
        WHEN (awayscore + homescore) = over_under THEN 'Push'
        ELSE NULL
    END;
        """
    ]

    # Connect to the database and execute updates
    with closing(psycopg2.connect(**DB_CONFIG)) as conn:
        with conn.cursor() as cursor:
            for query in updates:
                cursor.execute(query)
            conn.commit()

# Prefect flow
with Flow("Run SQL Updates") as flow:
    run_sql_updates()

# Run the flow
if __name__ == "__main__":
    flow.run()