"""
Bye Week API Loader
====================

This module loads NFL bye week data directly from the SportsData.io API
into the stats.byeweek table. Unlike the schedule-derived bye week builder,
this script can load bye weeks before the season starts.

Features:
    - Fetch bye weeks from SportsData.io API
    - Map API team codes to database teamid format
    - Upsert logic: Update existing records or insert new ones
    - Support for any season (default: current year)

Table Structure (stats.byeweek):
    - id: bigint (auto-generated)
    - created_at: timestamp (auto-generated)
    - teamid: varchar (e.g., 'KAN', 'SFO', 'NOR')
    - season: integer
    - bye_week: smallint

API Response Format:
    [{"Season":2026,"Week":5,"Team":"CAR"}, ...]

Usage:
    # Load bye weeks for 2026
    python load_byeweek_api.py
    
    # Or import and call directly
    from Utilities.load_byeweek_api import load_bye_weeks_from_api
    load_bye_weeks_from_api(season=2026)
"""

import os
import requests
import pandas as pd
from sqlalchemy import text
from prefect import task, flow
from prefect.logging import get_run_logger
from datetime import datetime

from db_utilis import get_connection


# ============================================================================
# TEAM ID MAPPING: API codes -> Database teamid
# ============================================================================

API_TO_DB_TEAM_MAP = {
    # Teams with different codes
    "KC": "KAN",
    "SF": "SFO", 
    "NO": "NOR",
    "NE": "NWE",
    "TB": "TAM",
    "GB": "GNB",
    "LV": "LVR",
    "LA": "LAR",
    # Teams with same codes (included for completeness)
    "ARI": "ARI",
    "ATL": "ATL",
    "BAL": "BAL",
    "BUF": "BUF",
    "CAR": "CAR",
    "CHI": "CHI",
    "CIN": "CIN",
    "CLE": "CLE",
    "DAL": "DAL",
    "DEN": "DEN",
    "DET": "DET",
    "HOU": "HOU",
    "IND": "IND",
    "JAX": "JAX",
    "LAC": "LAC",
    "LAR": "LAR",
    "MIA": "MIA",
    "MIN": "MIN",
    "NYG": "NYG",
    "NYJ": "NYJ",
    "PHI": "PHI",
    "PIT": "PIT",
    "SEA": "SEA",
    "TEN": "TEN",
    "WAS": "WAS",
}


# ============================================================================
# TASKS
# ============================================================================

@task(cache_policy=None)
def fetch_bye_weeks_from_api(season: int, api_key: str = os.environ.get("SPORTSDATA_API_KEY")) -> pd.DataFrame:
    """
    Fetch bye week data from SportsData.io API.
    
    Args:
        season: NFL season year (e.g., 2026)
        api_key: SportsData.io API key
        
    Returns:
        DataFrame with columns: teamid, season, bye_week
    """
    logger = get_run_logger()
    
    url = f"https://api.sportsdata.io/v3/nfl/scores/json/Byes/{season}REG?key={api_key}"
    logger.info(f"Fetching bye weeks from: {url}")
    
    try:
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()
        
        if not data:
            logger.warning(f"No bye week data returned for season {season}")
            return pd.DataFrame()
        
        logger.info(f"Received {len(data)} bye week records from API")
        
        # Transform API response to DataFrame
        records = []
        for item in data:
            api_team = item["Team"]
            db_team = API_TO_DB_TEAM_MAP.get(api_team, api_team)
            
            if api_team != db_team:
                logger.info(f"Mapped team: {api_team} -> {db_team}")
            
            records.append({
                "teamid": db_team,
                "season": item["Season"],
                "bye_week": item["Week"]
            })
        
        df = pd.DataFrame(records)
        logger.info(f"Processed {len(df)} bye week records")
        return df
        
    except requests.exceptions.RequestException as e:
        logger.error(f"API request failed: {e}")
        raise


@task(cache_policy=None)
def upsert_bye_weeks(bye_df: pd.DataFrame):
    """
    Upsert bye week data into stats.byeweek table.
    Updates existing records or inserts new ones.
    
    Args:
        bye_df: DataFrame with columns: teamid, season, bye_week
    """
    logger = get_run_logger()
    
    if bye_df.empty:
        logger.warning("No bye week data to upsert")
        return
    
    engine = get_connection()
    if engine is None:
        raise Exception("Failed to connect to the database")
    
    inserted = 0
    updated = 0
    
    with engine.begin() as conn:
        for _, row in bye_df.iterrows():
            teamid = row["teamid"]
            season = int(row["season"])
            bye_week = int(row["bye_week"])
            
            # Check if record exists
            check_query = text("""
                SELECT id, bye_week FROM stats.byeweek 
                WHERE teamid = :teamid AND season = :season
            """)
            existing = conn.execute(check_query, {"teamid": teamid, "season": season}).fetchone()
            
            if existing:
                # Update if bye_week changed
                if existing[1] != bye_week:
                    update_query = text("""
                        UPDATE stats.byeweek 
                        SET bye_week = :bye_week 
                        WHERE id = :id
                    """)
                    conn.execute(update_query, {"bye_week": bye_week, "id": existing[0]})
                    logger.info(f"Updated {teamid} {season}: week {existing[1]} -> {bye_week}")
                    updated += 1
                else:
                    logger.debug(f"No change for {teamid} {season}: week {bye_week}")
            else:
                # Insert new record
                insert_query = text("""
                    INSERT INTO stats.byeweek (teamid, season, bye_week)
                    VALUES (:teamid, :season, :bye_week)
                """)
                conn.execute(insert_query, {"teamid": teamid, "season": season, "bye_week": bye_week})
                logger.info(f"Inserted {teamid} {season}: week {bye_week}")
                inserted += 1
    
    logger.info(f"✅ Upsert complete: {inserted} inserted, {updated} updated")


# ============================================================================
# FLOW
# ============================================================================

@flow(name="Load Bye Weeks from API")
def load_bye_weeks_from_api(season: int = None):
    """
    Main flow to load bye weeks from API into database.
    
    Args:
        season: NFL season year. Defaults to current year.
    """
    logger = get_run_logger()
    
    if season is None:
        season = datetime.now().year
    
    logger.info(f"🏈 Loading bye weeks for season {season}")
    logger.info(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    # Fetch from API
    bye_df = fetch_bye_weeks_from_api(season)
    
    if bye_df.empty:
        logger.warning(f"No bye week data found for season {season}")
        return
    
    # Log summary
    logger.info(f"Bye weeks by week:")
    for week, count in bye_df.groupby("bye_week").size().items():
        teams = bye_df[bye_df["bye_week"] == week]["teamid"].tolist()
        logger.info(f"  Week {week}: {count} teams - {', '.join(teams)}")
    
    # Upsert to database
    upsert_bye_weeks(bye_df)
    
    logger.info(f"🎉 Bye week load complete for season {season}!")


# ============================================================================
# MAIN
# ============================================================================

if __name__ == "__main__":
    # Default to 2026 season
    load_bye_weeks_from_api(season=2026)
