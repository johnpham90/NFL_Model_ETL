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
        UPDATE stats.gamesummary
        SET spread = CASE 
                        WHEN vegas_line = 'Pick' THEN 0
                        ELSE SUBSTRING(vegas_line FROM '.*?([-+]?\d+(\.\d+)?)$')::NUMERIC
                    END;
        """,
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
          END;
        """,
        """
        UPDATE stats.gamesummary AS gs
        SET spreadteamcovered = 
            CASE
                WHEN gs.vegas_line = 'Pick' THEN 'Pick'
                WHEN gs.spreadfavoriteteam = gs.awayteamid AND (gs.awayscore + gs.spread) > gs.homescore THEN gs.awayteamid
                WHEN gs.spreadfavoriteteam = gs.hometeamid AND (gs.homescore + gs.spread) > gs.awayscore THEN gs.hometeamid
                WHEN gs.spreadfavoriteteam = gs.awayteamid AND (gs.awayscore + gs.spread) = gs.homescore THEN 'Push'
                WHEN gs.spreadfavoriteteam = gs.hometeamid AND (gs.homescore + gs.spread) = gs.awayscore THEN 'Push'
                WHEN gs.spreadfavoriteteam = gs.awayteamid AND (gs.awayscore + gs.spread) < gs.homescore THEN gs.hometeamid
                WHEN gs.spreadfavoriteteam = gs.hometeamid AND (gs.homescore + gs.spread) < gs.awayscore THEN gs.awayteamid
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