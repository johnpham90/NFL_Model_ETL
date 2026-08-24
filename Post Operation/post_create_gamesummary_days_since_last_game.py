"""
Game Summary - Days Since Last Game Calculator (Backfill)
==========================================================

This module calculates and updates the days_since_last_game fields for all
games in the gamesummary table. It tracks how many days have passed since
each team's previous game.

Features:
    - Calculate days since last game for both home and away teams
    - Reset tracking at the start of each new season
    - First game of season defaults to 0 days
    - Process games in chronological order within each season
    - Built with Prefect for workflow orchestration

Usage:
    # Run backfill for a specific season
    run_game_days_backfill(season=2024)

Data Processing:
    1. Pull all games for the specified season
    2. Validate and parse date strings ("Mon DD, YYYY" format)
    3. Sort games chronologically
    4. Calculate days since each team's last appearance
    5. Update database with calculated values

Note:
    Handles date format "Mon DD, YYYY" (e.g., "Sep 08, 2024")
"""

from prefect import task, flow
from sqlalchemy import text
import pandas as pd
from datetime import datetime
import sys
from typing import Dict

# Add parent directory to path for imports
sys.path.append("c:/NFL Predictive Model/ETL/NFL_Model_ETL/")
from Utilities.db_utilis import get_connection


@task
def pull_games_by_season(season: int) -> pd.DataFrame:
    engine = get_connection()
    if engine is None:
        raise Exception("DB connection failed.")
    
    query = text("""
        SELECT gamesummaryid, hometeamid, awayteamid, date, season
        FROM stats.gamesummary
        WHERE season = :season
        ORDER BY TO_DATE(date, 'Mon DD, YYYY') ASC
    """)
    
    # Use engine.connect() to get an active connection
    with engine.connect() as conn:
        df = pd.read_sql_query(query, conn, params={"season": season})
    
    return df


@task
def validate_and_parse_dates(df: pd.DataFrame) -> pd.DataFrame:
    df["parsed_date"] = pd.to_datetime(df["date"], format="%b %d, %Y", errors="coerce")

    invalid_rows = df[df["parsed_date"].isna()]
    if not invalid_rows.empty:
        print("⚠️ Found invalid date values:")
        print(invalid_rows[["gamesummaryid", "date"]])
        raise ValueError(f"{len(invalid_rows)} rows have invalid date format.")

    # 🔧 CRITICAL FIX: Sort by parsed_date after parsing
    df = df.sort_values(['season', 'parsed_date']).reset_index(drop=True)
    
    print(f"✅ Data sorted - Date range: {df['parsed_date'].min()} to {df['parsed_date'].max()}")
    print(f"✅ First 5 game dates after sorting:")
    print(df[['gamesummaryid', 'date', 'parsed_date']].head())

    return df


@task
def calculate_days_since_last_game(df: pd.DataFrame) -> pd.DataFrame:
    print(f"🔍 Starting calculation for {len(df)} games")
    
    last_played: Dict[str, datetime] = {}
    home_days = []
    away_days = []
    current_season = None

    for idx, row in df.iterrows():
        season = row["season"]
        if season != current_season:
            print(f"🔄 New season detected: {season}, resetting tracker")
            last_played = {}
            current_season = season

        home_team = row["hometeamid"]
        away_team = row["awayteamid"]
        game_date = row["parsed_date"]
        
        # Debug the first few games
        if idx < 5:
            print(f"🎮 Game {idx}: {home_team} vs {away_team} on {game_date.strftime('%Y-%m-%d')}")

        home_last = (game_date - last_played[home_team]).days if home_team in last_played else 0
        away_last = (game_date - last_played[away_team]).days if away_team in last_played else 0

        if idx < 5:
            print(f"   Result - Home: {home_last}, Away: {away_last}")

        home_days.append(home_last)
        away_days.append(away_last)

        last_played[home_team] = game_date
        last_played[away_team] = game_date

    df["days_since_last_game_hometeam"] = home_days
    df["days_since_last_game_awayteam"] = away_days
    
    # Check the results
    print(f"🎯 Final results summary:")
    print(f"   Home days range: {min(home_days)} to {max(home_days)}")
    print(f"   Away days range: {min(away_days)} to {max(away_days)}")
    print(f"   Negative days count: {(pd.Series(home_days + away_days) < 0).sum()}")
    
    return df

@task
def update_days_in_db(df: pd.DataFrame):
    engine = get_connection()
    if engine is None:
        raise Exception("DB connection failed.")
    
    with engine.connect() as conn:
        with conn.begin():  # Start transaction
            for _, row in df.iterrows():
                conn.execute(text("""
                    UPDATE stats.gamesummary
                    SET 
                        days_since_last_game_hometeam = :home_days,
                        days_since_last_game_awayteam = :away_days
                    WHERE gamesummaryid = :gsid
                """), {
                    "home_days": row["days_since_last_game_hometeam"],
                    "away_days": row["days_since_last_game_awayteam"],
                    "gsid": row["gamesummaryid"]
                })


@flow
def run_game_days_backfill(season: int):
    df = pull_games_by_season(season)
    df = validate_and_parse_dates(df)  
    df = calculate_days_since_last_game(df)
    update_days_in_db(df)

if __name__ == "__main__":
    run_game_days_backfill(season=2025)