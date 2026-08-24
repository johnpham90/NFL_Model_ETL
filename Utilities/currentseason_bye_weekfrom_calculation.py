"""
Current Season Bye Week Distance Calculator
============================================

This module calculates the number of weeks from or since each team's bye week
for the current season schedule. The "weeks from bye" metric is useful for
analyzing team freshness and predicting game outcomes.

Calculation Logic:
    - Positive values: Weeks UNTIL the bye week (before bye)
    - Negative values: Weeks SINCE the bye week (after bye)
    - Zero: The bye week itself

Features:
    - Update hometeam_weeks_from_bye and awayteam_weeks_from_bye columns
    - Uses the byeweek reference table for bye week lookup
    - Built with Prefect for workflow orchestration
    - Includes pre/post update verification logging

Prerequisites:
    - Bye week data must be loaded in stats.byeweek table
    - Current season schedule must be imported first
    - Should be run once at the beginning of each season

Usage:
    from Utilities.currentseason_bye_weekfrom_calculation import update_current_season_schedule
    update_current_season_schedule()
"""

import logging
import time
from datetime import datetime
from sqlalchemy import text

# Prefect workflow orchestration imports
from prefect import task, flow
from prefect.logging import get_run_logger

from db_utilis import get_connection

# ============================================================================
# TASKS (your existing functions with @task decorator)
# ============================================================================

@task(cache_policy=None)
def update_weeks_from_bye_schedule_season(season: str, connection):
    """Update hometeam_weeks_from_bye and awayteam_weeks_from_bye for current season schedule"""
    logger = get_run_logger()
    logger.info(f"Processing current season schedule for season {season}...")
    
    # Check values BEFORE update (check both home and away)
    pre_check = text("""
    SELECT 
        CASE WHEN hometeamid = 'NOR' THEN hometeam_weeks_from_bye 
             WHEN awayteamid = 'NOR' THEN awayteam_weeks_from_bye 
             ELSE NULL END as nor_weeks_from_bye,
        CASE WHEN hometeamid = 'NOR' THEN 'HOME' 
             WHEN awayteamid = 'NOR' THEN 'AWAY' 
             ELSE NULL END as nor_position,
        hometeamid, awayteamid, week
    FROM stats.currentseasonschedule 
    WHERE season = :season AND week = 1 AND (hometeamid = 'NOR' OR awayteamid = 'NOR')
    """)
    
    pre_result = connection.execute(pre_check, {"season": season}).fetchone()
    if pre_result:
        logger.info(f"BEFORE UPDATE - NOR ({pre_result[1]}) Week {pre_result[4]}: weeks_from_bye={pre_result[0]} in {pre_result[2]} vs {pre_result[3]}")
    else:
        logger.info(f"BEFORE UPDATE - No NOR game found in week 1 of {season}")
        # Try a different team/week combo
        alt_check = text("""
        SELECT hometeamid, awayteamid, hometeam_weeks_from_bye, awayteam_weeks_from_bye, week
        FROM stats.currentseasonschedule 
        WHERE season = :season AND week = 1 
        LIMIT 1
        """)
        alt_result = connection.execute(alt_check, {"season": season}).fetchone()
        if alt_result:
            logger.info(f"BEFORE UPDATE - Week {alt_result[4]}: {alt_result[0]} vs {alt_result[1]}: home={alt_result[2]}, away={alt_result[3]}")
        else:
            logger.info(f"BEFORE UPDATE - No games found for {season} week 1")
    
    # UPDATE query for current season schedule table
    # Note: season is string in currentseasonschedule but integer in byeweek
    update_sql = text("""
    UPDATE stats.currentseasonschedule css
    SET 
        hometeam_weeks_from_bye = (
            SELECT CASE 
                WHEN bw_home.bye_week IS NULL THEN NULL
                WHEN css.week < bw_home.bye_week THEN bw_home.bye_week - css.week
                WHEN css.week > bw_home.bye_week THEN -(css.week - bw_home.bye_week)
                ELSE 0
            END
            FROM stats.byeweek bw_home 
            WHERE bw_home.season = CAST(css.season AS INTEGER) AND bw_home.teamid = css.hometeamid
        ),
        awayteam_weeks_from_bye = (
            SELECT CASE 
                WHEN bw_away.bye_week IS NULL THEN NULL
                WHEN css.week < bw_away.bye_week THEN bw_away.bye_week - css.week
                WHEN css.week > bw_away.bye_week THEN -(css.week - bw_away.bye_week)
                ELSE 0
            END
            FROM stats.byeweek bw_away 
            WHERE bw_away.season = CAST(css.season AS INTEGER) AND bw_away.teamid = css.awayteamid
        )
    WHERE css.season = :season;
    """)
    
    try:
        logger.info("Executing UPDATE query...")
        result = connection.execute(update_sql, {"season": season})
        logger.info(f"UPDATE affected {result.rowcount} rows")
        
        # Check values IMMEDIATELY after update (check both home and away)
        post_check = text("""
        SELECT 
            CASE WHEN hometeamid = 'NOR' THEN hometeam_weeks_from_bye 
                 WHEN awayteamid = 'NOR' THEN awayteam_weeks_from_bye 
                 ELSE NULL END as nor_weeks_from_bye,
            CASE WHEN hometeamid = 'NOR' THEN 'HOME' 
                 WHEN awayteamid = 'NOR' THEN 'AWAY' 
                 ELSE NULL END as nor_position,
            hometeamid, awayteamid, week
        FROM stats.currentseasonschedule 
        WHERE season = :season AND week = 1 AND (hometeamid = 'NOR' OR awayteamid = 'NOR')
        """)
        
        post_result = connection.execute(post_check, {"season": season}).fetchone()
        if post_result:
            logger.info(f"IMMEDIATELY AFTER UPDATE - NOR ({post_result[1]}) Week {post_result[4]}: weeks_from_bye={post_result[0]} in {post_result[2]} vs {post_result[3]}")
        else:
            logger.info(f"AFTER UPDATE - No NOR game found in week 1 of {season}")
        
        # Check a few more samples
        sample_check = text("""
        SELECT 
            week, 
            hometeamid, 
            hometeam_weeks_from_bye,
            awayteamid,
            awayteam_weeks_from_bye
        FROM stats.currentseasonschedule 
        WHERE season = :season 
        ORDER BY week 
        LIMIT 3
        """)
        
        sample_result = connection.execute(sample_check, {"season": season}).fetchall()
        logger.info(f"Sample results after update:")
        for row in sample_result:
            logger.info(f"  Week {row[0]}: {row[1]}={row[2]}, {row[3]}={row[4]}")
            
        return result.rowcount
        
    except Exception as e:
        logger.error(f"Error updating season {season}: {e}")
        import traceback
        logger.error(traceback.format_exc())
        raise

@task(cache_policy=None)
def update_current_season_schedule():
    """Update weeks_from_bye for current season schedule (2025)"""
    logger = get_run_logger()
    
    # Connect to database
    engine = get_connection()
    if engine is None:
        raise Exception("Unable to connect to the database.")
    
    logger.info("NFL Current Season Schedule Weeks From Bye Update Process")
    logger.info(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    overall_start = time.time()
    
    # Current season (as string to match currentseasonschedule table)
    current_season = "2026"
    
    try:
        with engine.begin() as connection:
            
            # Check if season exists in currentseasonschedule
            check_season = text("""
            SELECT COUNT(*) as game_count 
            FROM stats.currentseasonschedule 
            WHERE season = :season
            """)
            
            season_check = connection.execute(check_season, {"season": current_season}).fetchone()
            if season_check[0] == 0:
                logger.warning(f"No games found in currentseasonschedule for season {current_season}")
                return
            
            logger.info(f"Found {season_check[0]} games in currentseasonschedule for season {current_season}")
            
            # Check if bye week data exists
            bye_check = text("""
            SELECT COUNT(*) as team_count 
            FROM stats.byeweek 
            WHERE season = :season
            """)
            
            bye_result = connection.execute(bye_check, {"season": int(current_season)}).fetchone()
            if bye_result[0] == 0:
                logger.warning(f"No bye week data found for season {current_season}")
                return
            
            logger.info(f"Found bye week data for {bye_result[0]} teams in season {current_season}")
            
            # Update the schedule
            season_start = time.time()
            updated_count = update_weeks_from_bye_schedule_season(current_season, connection)
            season_time = time.time() - season_start
            
            # Final summary
            overall_time = time.time() - overall_start
            logger.info("🎉 CURRENT SEASON SCHEDULE UPDATE COMPLETE!")
            logger.info(f"Season: {current_season}")
            logger.info(f"Games Updated: {updated_count:,}")
            logger.info(f"Total Time: {overall_time:.1f} seconds")

    except Exception as main_error:
        logger.error(f"Main process error: {main_error}")
        raise

@task(cache_policy=None)
def update_specific_season_schedule(season: str):
    """Update weeks_from_bye for a specific season in currentseasonschedule (for testing)"""
    logger = get_run_logger()
    
    engine = get_connection()
    if engine is None:
        raise Exception("Unable to connect to the database.")
    
    logger.info(f"Processing Current Season Schedule for Season: {season}")
    
    try:
        with engine.begin() as connection:
            updated_count = update_weeks_from_bye_schedule_season(season, connection)
            logger.info(f"✅ Season {season} schedule complete! Updated {updated_count} games")
            
    except Exception as e:
        logger.error(f"Error processing season {season}: {e}")
        raise

@task(cache_policy=None)
def verify_schedule_results(season: str):
    """Verify the results for a specific season in currentseasonschedule"""
    logger = get_run_logger()
    
    engine = get_connection()
    if engine is None:
        raise Exception("Unable to connect to the database.")
    
    verify_sql = text("""
    SELECT 
        week,
        day,
        date,
        hometeamid,
        awayteamid,
        hometeam_weeks_from_bye,
        awayteam_weeks_from_bye
    FROM stats.currentseasonschedule 
    WHERE season = :season
    ORDER BY week, date
    LIMIT 10;
    """)
    
    try:
        with engine.begin() as connection:
            result = connection.execute(verify_sql, {"season": season})
            
            logger.info(f"Sample results for season {season} current schedule:")
            logger.info("Week | Day | Date       | Home Team | Home W+/- | Away Team | Away W+/-")
            logger.info("-" * 75)
            
            for row in result:
                logger.info(f"{row[0]:4} | {row[1]:3} | {row[2]} | {row[3]:9} | {row[5]:8} | {row[4]:9} | {row[6]:8}")
                
    except Exception as e:
        logger.error(f"Error verifying results: {e}")
        raise

@task(cache_policy=None)
def get_bye_week_summary(season: str):
    """Show bye week summary for verification"""
    logger = get_run_logger()
    
    engine = get_connection()
    if engine is None:
        raise Exception("Unable to connect to the database.")
    
    summary_sql = text("""
    SELECT 
        bw.bye_week,
        COUNT(*) as team_count,
        STRING_AGG(bw.teamid, ', ' ORDER BY bw.teamid) as teams
    FROM stats.byeweek bw 
    WHERE bw.season = :season
    GROUP BY bw.bye_week
    ORDER BY bw.bye_week;
    """)
    
    try:
        with engine.begin() as connection:
            result = connection.execute(summary_sql, {"season": int(season)})
            
            logger.info(f"Bye week summary for season {season}:")
            logger.info("Week | Teams | Team IDs")
            logger.info("-" * 50)
            
            for row in result:
                logger.info(f"{row[0]:4} | {row[1]:5} | {row[2]}")
                
    except Exception as e:
        logger.error(f"Error getting bye week summary: {e}")
        raise

# ============================================================================
# FLOWS (your main functions with @flow decorator)
# ============================================================================

@flow(name="nfl-current-schedule-weeks-from-bye")
def main():
    """Main function - choose your processing option"""
    
    # Option 1: Update current season (2025)
    update_current_season_schedule()
    
    # Option 2: Update specific season for testing  
    # update_specific_season_schedule("2025")
    
    # Option 3: Verify results
    # verify_schedule_results("2025")
    
    # Option 4: Show bye week summary
    # get_bye_week_summary("2025")

if __name__ == "__main__":
    main()

