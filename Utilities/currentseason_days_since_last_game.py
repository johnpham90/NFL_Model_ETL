"""
Current Season Days Since Last Game Calculator
===============================================

This module calculates the number of days since each team's last game for
the current season schedule. This data is useful for analyzing rest advantages
and predicting game outcomes.

Features:
    - Calculate days since last game for both home and away teams
    - Handle Week 1 appropriately (set to 0 days)
    - Process data chronologically by season and date
    - Update currentseasonschedule table with calculated values
    - Built with Prefect for workflow orchestration

Usage:
    # Run as a Prefect flow
    from Utilities.currentseason_days_since_last_game import run_schedule_days_flow
    run_schedule_days_flow(season="2025")

Note:
    - Must be run after the current season schedule is imported
    - Should be run once at the beginning of each season
    - Updates days_since_last_game_hometeam and days_since_last_game_awayteam columns
"""

from prefect import task, flow
from sqlalchemy import text
import pandas as pd
from datetime import datetime
from typing import Dict

from db_utilis import get_connection


@task
def pull_schedule_by_season(season: str) -> pd.DataFrame:
    """Pull current season schedule data for a specific season"""
    engine = get_connection()
    if engine is None:
        raise Exception("DB connection failed.")
    
    query = text("""
        SELECT id, hometeamid, awayteamid, date, season, week, day, time
        FROM stats.currentseasonschedule
        WHERE season = :season
        ORDER BY date ASC, time ASC
    """)
    df = pd.read_sql_query(query, engine, params={"season": season})
    print(f"📅 Pulled {len(df)} games for season {season}")
    return df


@task
def validate_and_parse_schedule_dates(df: pd.DataFrame) -> pd.DataFrame:
    """Validate and parse dates from the schedule table"""
    # The date field appears to be in 'YYYY-MM-DD' format based on the JSON sample
    df["parsed_date"] = pd.to_datetime(df["date"], format="%Y-%m-%d", errors="coerce")

    invalid_rows = df[df["parsed_date"].isna()]
    if not invalid_rows.empty:
        print("⚠️ Found invalid date values:")
        print(invalid_rows[["id", "date"]])
        raise ValueError(f"{len(invalid_rows)} rows have invalid date format.")

    # Sort by parsed_date to ensure chronological order
    df = df.sort_values(['season', 'parsed_date', 'time']).reset_index(drop=True)
    
    print(f"✅ Data sorted - Date range: {df['parsed_date'].min()} to {df['parsed_date'].max()}")
    print(f"✅ First 5 game dates after sorting:")
    print(df[['id', 'week', 'day', 'date', 'parsed_date']].head())

    return df


@task
def calculate_days_since_last_game_schedule(df: pd.DataFrame) -> pd.DataFrame:
    """Calculate days since last game for each team in the schedule"""
    print(f"🔍 Starting calculation for {len(df)} scheduled games")
    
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
        week = row["week"]
        
        # Debug the first few games
        if idx < 5:
            print(f"🎮 Game {idx} (Week {week}): {home_team} vs {away_team} on {game_date.strftime('%Y-%m-%d')}")

        # For current season schedule: Week 1 = 0 days, subsequent weeks calculate from last game
        if week == 1:
            # Week 1 is always 0 since this is isolated to current season only
            home_last = 0
            away_last = 0
        else:
            # Calculate days since last game for each team
            home_last = (game_date - last_played[home_team]).days if home_team in last_played else 0
            away_last = (game_date - last_played[away_team]).days if away_team in last_played else 0

        if idx < 5:
            print(f"   Result - Home: {home_last}, Away: {away_last}")

        home_days.append(home_last)
        away_days.append(away_last)

        # Update last played date for both teams (even for week 1 to establish baseline)
        last_played[home_team] = game_date
        last_played[away_team] = game_date

    df["days_since_last_game_hometeam"] = home_days
    df["days_since_last_game_awayteam"] = away_days
    
    # Check the results
    print(f"🎯 Final results summary:")
    print(f"   Home days range: {min(home_days)} to {max(home_days)}")
    print(f"   Away days range: {min(away_days)} to {max(away_days)}")
    print(f"   Week 1 games (should be 0): {(pd.Series(home_days + away_days) == 0).sum()}")
    print(f"   Games with 7+ day breaks: {(pd.Series(home_days + away_days) >= 7).sum()}")
    
    return df


@task
def update_schedule_days_in_db(df: pd.DataFrame):
    """Update the currentseasonschedule table with calculated days since last game"""
    engine = get_connection()
    if engine is None:
        raise Exception("DB connection failed.")
    
    print(f"🔄 Updating {len(df)} records in database...")
    
    with engine.begin() as conn:
        for idx, row in df.iterrows():
            conn.execute(text("""
                UPDATE stats.currentseasonschedule
                SET 
                    days_since_last_game_hometeam = :home_days,
                    days_since_last_game_awayteam = :away_days
                WHERE id = :record_id
            """), {
                "home_days": row["days_since_last_game_hometeam"],
                "away_days": row["days_since_last_game_awayteam"],
                "record_id": row["id"]
            })
            
            if idx < 5:  # Log first few updates for verification
                print(f"   Updated ID {row['id']}: {row['hometeamid']}({row['days_since_last_game_hometeam']}) vs {row['awayteamid']}({row['days_since_last_game_awayteam']})")
    
    print("✅ Database update complete!")


@task
def verify_schedule_update(season: str):
    """Verify the update results in the database"""
    engine = get_connection()
    if engine is None:
        raise Exception("DB connection failed.")
    
    verify_query = text("""
        SELECT 
            week,
            day,
            date,
            hometeamid,
            awayteamid,
            days_since_last_game_hometeam,
            days_since_last_game_awayteam
        FROM stats.currentseasonschedule
        WHERE season = :season
        ORDER BY date, time
        LIMIT 10
    """)
    
    df_verify = pd.read_sql_query(verify_query, engine, params={"season": season})
    
    print(f"🔍 Verification results for season {season}:")
    print("Week | Day | Date       | Home Team | Home Days | Away Team | Away Days")
    print("-" * 75)
    
    for _, row in df_verify.iterrows():
        print(f"{row['week']:4} | {row['day']:3} | {row['date']} | {row['hometeamid']:9} | {row['days_since_last_game_hometeam']:8} | {row['awayteamid']:9} | {row['days_since_last_game_awayteam']:8}")


@task
def get_schedule_summary(season: str):
    """Get summary statistics for the schedule"""
    engine = get_connection()
    if engine is None:
        raise Exception("DB connection failed.")
    
    summary_query = text("""
        SELECT 
            COUNT(*) as total_games,
            MIN(days_since_last_game_hometeam) as min_home_days,
            MAX(days_since_last_game_hometeam) as max_home_days,
            AVG(days_since_last_game_hometeam) as avg_home_days,
            MIN(days_since_last_game_awayteam) as min_away_days,
            MAX(days_since_last_game_awayteam) as max_away_days,
            AVG(days_since_last_game_awayteam) as avg_away_days
        FROM stats.currentseasonschedule
        WHERE season = :season
    """)
    
    df_summary = pd.read_sql_query(summary_query, engine, params={"season": season})
    
    print(f"📊 Summary statistics for season {season}:")
    print(f"   Total games: {df_summary['total_games'].iloc[0]}")
    print(f"   Home team days - Min: {df_summary['min_home_days'].iloc[0]}, Max: {df_summary['max_home_days'].iloc[0]}, Avg: {df_summary['avg_home_days'].iloc[0]:.1f}")
    print(f"   Away team days - Min: {df_summary['min_away_days'].iloc[0]}, Max: {df_summary['max_away_days'].iloc[0]}, Avg: {df_summary['avg_away_days'].iloc[0]:.1f}")


@flow(name="nfl-schedule-days-since-last-game")
def run_schedule_days_backfill(season: str):
    """Main flow to calculate and update days since last game for current season schedule"""
    print(f"🏈 Starting Days Since Last Game calculation for season {season}")
    print(f"🕐 Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    df = pull_schedule_by_season(season)
    df = validate_and_parse_schedule_dates(df)  
    df = calculate_days_since_last_game_schedule(df)
    update_schedule_days_in_db(df)
    
    # Verification steps
    verify_schedule_update(season)
    get_schedule_summary(season)
    
    print(f"🎉 Process complete for season {season}!")


@flow(name="nfl-schedule-days-verification-only")
def verify_only(season: str):
    """Flow to just verify results without updating"""
    print(f"🔍 Verification only for season {season}")
    verify_schedule_update(season)
    get_schedule_summary(season)


if __name__ == "__main__":
    # Option 1: Run the full process for current season
    run_schedule_days_backfill(season="2026")
    
    # Option 2: Just verify results
    # verify_only(season="2025")