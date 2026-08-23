"""Load a season roster into stats.currentseasonroster.

Run without arguments for terminal prompts:
    python Utilities/current_roster.py

Modes:
    update: bulk-update players from the CSV and preserve missing players.
    fresh: delete the current roster and load the selected season CSV.

Examples:
    python Utilities/current_roster.py --season 2026 --mode update
    python Utilities/current_roster.py --season 2027 --mode fresh
"""

from pathlib import Path
import argparse
import sys

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
try:
    from Utilities.db_utilis import DB_PARAMS
except ModuleNotFoundError:
    from db_utilis import DB_PARAMS


class RosterCsvLoader:
    DB_PARAMS = DB_PARAMS.copy()
    SOURCE_ROOT = Path(r"C:\NFLStats\data")
    DB_COLUMNS = [
        "playername", "playerid", "teamid", "status", "position",
        "games_played", "games_started", "years", "av",
    ]
    TEAM_CODES = {
        "ARI", "ATL", "BAL", "BUF", "CAR", "CHI", "CIN", "CLE", "DAL",
        "DEN", "DET", "GNB", "HOU", "IND", "JAX", "KAN", "LAC", "LAR",
        "LVR", "MIA", "MIN", "NWE", "NOR", "NYG", "NYJ", "PHI", "PIT",
        "SEA", "SFO", "TAM", "TEN", "WAS",
    }

    def __init__(self, season: str = "2026", source_directory: Path = None):
        self.season = str(season)
        self.source_directory = source_directory or self.SOURCE_ROOT / self.season / f"{self.season}_Roster"

    def connect_to_database(self):
        try:
            conn = psycopg2.connect(**self.DB_PARAMS)
            print("Successfully connected to database")
            return conn
        except Exception as error:
            print(f"Error connecting to database: {error}")
            return None

    def find_source_csv(self) -> Path:
        if not self.source_directory.is_dir():
            raise FileNotFoundError(f"Roster directory does not exist: {self.source_directory}")
        csv_files = sorted(self.source_directory.glob("*.csv"))
        if not csv_files:
            raise FileNotFoundError(f"No CSV files found in {self.source_directory}")
        return csv_files[0]

    def load_roster_csv(self, csv_path: Path = None) -> pd.DataFrame:
        source_path = csv_path or self.find_source_csv()
        if not source_path.is_file() or source_path.stat().st_size == 0:
            raise ValueError(f"Roster CSV is missing or empty: {source_path}")

        try:
            source_df = pd.read_csv(
                source_path,
                dtype={"playername": "string", "playerid": "string", "teamid": "string"},
            )
        except Exception as error:
            raise ValueError(f"Unable to read roster CSV {source_path}: {error}") from error

        required_columns = {"playername", "playerid", "teamid", "pos", "experience"}
        missing_columns = required_columns.difference(source_df.columns)
        if missing_columns:
            raise ValueError(f"Roster CSV is missing columns: {sorted(missing_columns)}")
        if source_df.empty:
            raise ValueError(f"Roster CSV contains no rows: {source_path}")

        if "season" in source_df.columns:
            seasons = source_df["season"].dropna().astype(str).str.strip()
            if not seasons.eq(self.season).all():
                raise ValueError(f"Roster CSV contains seasons other than {self.season}: {sorted(seasons.unique())}")

        normalized_df = pd.DataFrame({
            "playername": source_df["playername"].astype("string").str.strip(),
            "playerid": source_df["playerid"].astype("string").str.strip(),
            "teamid": source_df["teamid"].astype("string").str.strip().str.upper(),
            "status": None,
            "position": source_df["pos"].astype("string").str.strip(),
            "games_played": None,
            "games_started": None,
            "years": source_df["experience"].astype("string").str.strip(),
            "av": None,
        })

        blank_names = normalized_df["playername"].isna() | normalized_df["playername"].eq("")
        blank_ids = normalized_df["playerid"].isna() | normalized_df["playerid"].eq("")
        if blank_names.any() or blank_ids.any():
            raise ValueError("Roster CSV contains blank player names or player IDs")

        duplicate_ids = normalized_df.loc[
            normalized_df["playerid"].duplicated(keep=False), "playerid"
        ].unique().tolist()
        if duplicate_ids:
            raise ValueError(f"Roster CSV contains duplicate player IDs: {duplicate_ids[:10]}")

        invalid_teams = sorted(set(normalized_df["teamid"]) - self.TEAM_CODES)
        if invalid_teams:
            raise ValueError(f"Roster CSV contains invalid team IDs: {invalid_teams}")
        return normalized_df[self.DB_COLUMNS]

    @staticmethod
    def _value_or_none(value):
        return None if pd.isna(value) else value

    @staticmethod
    def _database_values(row):
        return tuple(None if pd.isna(row[column]) else row[column] for column in RosterCsvLoader.DB_COLUMNS)

    def insert_roster_data_to_db(self, df: pd.DataFrame) -> bool:
        """Replace the current roster atomically with validated CSV data."""
        if df.empty:
            print("No data to insert into database")
            return False
        conn = self.connect_to_database()
        if not conn:
            return False
        try:
            with conn.cursor() as cursor:
                cursor.execute("DELETE FROM stats.currentseasonroster")
                execute_values(
                    cursor,
                    """
                    INSERT INTO stats.currentseasonroster
                        (playername, playerid, teamid, status, position,
                         games_played, games_started, years, av)
                    VALUES %s
                    """,
                    [self._database_values(row) for _, row in df.iterrows()],
                    page_size=1000,
                )
            conn.commit()
            print(f"Successfully replaced roster with {len(df)} players")
            return True
        except Exception as error:
            conn.rollback()
            print(f"Error replacing roster data: {error}")
            return False
        finally:
            conn.close()

    def smart_upsert_roster_data_to_db(self, df: pd.DataFrame) -> bool:
        """Update CSV roster fields without deleting absent players or enrichment data."""
        if df.empty:
            print("No data to upsert into database")
            return False
        conn = self.connect_to_database()
        if not conn:
            return False
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    CREATE TEMP TABLE roster_stage
                    (LIKE stats.currentseasonroster INCLUDING DEFAULTS)
                    ON COMMIT DROP
                """)
                execute_values(
                    cursor,
                    """
                    INSERT INTO roster_stage
                        (playername, playerid, teamid, status, position,
                         games_played, games_started, years, av)
                    VALUES %s
                    """,
                    [self._database_values(row) for _, row in df.iterrows()],
                    page_size=1000,
                )
                cursor.execute("""
                    UPDATE stats.currentseasonroster AS target
                    SET playername = stage.playername,
                        teamid = stage.teamid,
                        position = stage.position,
                        years = stage.years,
                        updated_at = CURRENT_TIMESTAMP
                    FROM roster_stage AS stage
                    WHERE target.playerid = stage.playerid
                """)
                updated_count = cursor.rowcount
                cursor.execute("""
                    INSERT INTO stats.currentseasonroster
                        (playername, playerid, teamid, status, position,
                         games_played, games_started, years, av)
                    SELECT stage.playername, stage.playerid, stage.teamid, stage.status,
                           stage.position, stage.games_played, stage.games_started,
                           stage.years, stage.av
                    FROM roster_stage AS stage
                    WHERE NOT EXISTS (
                        SELECT 1 FROM stats.currentseasonroster AS target
                        WHERE target.playerid = stage.playerid
                    )
                """)
                inserted_count = cursor.rowcount
            conn.commit()
            print(f"Successfully updated {updated_count} players and inserted {inserted_count} new players")
            return True
        except Exception as error:
            conn.rollback()
            print(f"Error updating roster data: {error}")
            return False
        finally:
            conn.close()

    def run(self, replace: bool) -> bool:
        try:
            source_path = self.find_source_csv()
            print(f"Loading roster CSV: {source_path}")
            roster_df = self.load_roster_csv(source_path)
            print(f"Validated {len(roster_df)} roster rows for {roster_df['teamid'].nunique()} teams")
            return self.insert_roster_data_to_db(roster_df) if replace else self.smart_upsert_roster_data_to_db(roster_df)
        except (FileNotFoundError, ValueError) as error:
            print(f"Roster load failed validation: {error}")
            return False


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Load an NFL roster into PostgreSQL")
    parser.add_argument("--season", default="2026", help="Roster season to load")
    parser.add_argument(
        "--mode", choices=("fresh", "update"), default="update",
        help="fresh replaces the table; update preserves players missing from the CSV",
    )
    if len(sys.argv) == 1:
        season = input("Season (default 2026): ").strip() or "2026"
        mode = input("Load mode: fresh or update (default update): ").strip().lower() or "update"
        if mode not in {"fresh", "update"}:
            parser.error("Load mode must be fresh or update")
    else:
        args = parser.parse_args()
        season = args.season
        mode = args.mode

    loader = RosterCsvLoader(season=season)
    success = loader.run(replace=mode == "fresh")
    print("Roster load completed successfully!" if success else "Roster load failed")