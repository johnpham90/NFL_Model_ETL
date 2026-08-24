"""
Game Summary - Weeks From Bye Calculator (Backfill)
====================================================

This module calculates and updates the weeks_from_bye fields for all historical
games in the gamesummary table. It determines how many weeks before or after
each team's bye week a game occurred.

Calculation Logic:
    - Positive values: Weeks UNTIL the bye week (before bye)
    - Negative values: Weeks SINCE the bye week (after bye)  
    - Zero: The bye week itself (team not playing)

Features:
    - Process all seasons from 2004 to present
    - Update both hometeam_weeks_from_bye and awayteam_weeks_from_bye
    - Uses byeweek reference table for lookup
    - Built with Prefect for workflow orchestration
    - Includes verification logging before/after updates
    - Single season processing available for testing

Usage:
    # Backfill all seasons
    backfill_weeks_from_bye_all()
    
    # Single season
    backfill_single_season(2024)

Prerequisites:
    - Bye week data must be loaded in stats.byeweek table
    - Game summary data must exist for the season(s) being processed
"""

import sys
import logging
import time
from datetime import datetime
from sqlalchemy import text

# Prefect workflow orchestration imports
from prefect import task, flow
from prefect.logging import get_run_logger

# Add parent directory to path for imports
sys.path.append("c:/NFL Predictive Model/ETL/NFL_Model_ETL/")
from Utilities.db_utilis import get_connection

# ============================================================================
# TASKS (your existing functions with @task decorator)
# ============================================================================

@task(cache_policy=None)
def update_weeks_from_bye_season(season: int, connection):
    """Update hometeam_weeks_from_bye and awayteam_weeks_from_bye for entire season"""
    logger = get_run_logger()
    logger.info(f"Processing season {season}...")
    
    # Check values BEFORE update (check both home and away)
    pre_check = text("""
    SELECT 
        CASE WHEN hometeamid = 'NOR' THEN hometeam_weeks_from_bye 
             WHEN awayteamid = 'NOR' THEN awayteam_weeks_from_bye 
             ELSE NULL END as nor_weeks_from_bye,
        CASE WHEN hometeamid = 'NOR' THEN 'HOME' 
             WHEN awayteamid = 'NOR' THEN 'AWAY' 
             ELSE NULL END as nor_position,
        hometeamid, awayteamid
    FROM stats.gamesummary 
    WHERE season = :season AND week = 1 AND (hometeamid = 'NOR' OR awayteamid = 'NOR')
    """)
    
    pre_result = connection.execute(pre_check, {"season": season}).fetchone()
    if pre_result:
        logger.info(f"BEFORE UPDATE - NOR ({pre_result[1]}): weeks_from_bye={pre_result[0]} in {pre_result[2]} vs {pre_result[3]}")
    else:
        logger.info(f"BEFORE UPDATE - No NOR game found in week 1 of {season}")
        # Try a different team/week combo
        alt_check = text("""
        SELECT hometeamid, awayteamid, hometeam_weeks_from_bye, awayteam_weeks_from_bye 
        FROM stats.gamesummary 
        WHERE season = :season AND week = 1 
        LIMIT 1
        """)
        alt_result = connection.execute(alt_check, {"season": season}).fetchone()
        if alt_result:
            logger.info(f"BEFORE UPDATE - {alt_result[0]} vs {alt_result[1]}: home={alt_result[2]}, away={alt_result[3]}")
        else:
            logger.info(f"BEFORE UPDATE - No games found for {season} week 1")
    
    # CORRECT update query using bye week table
    update_sql = text("""
    UPDATE stats.gamesummary gs
    SET 
        hometeam_weeks_from_bye = (
            SELECT CASE 
                WHEN bw_home.bye_week IS NULL THEN NULL
                WHEN gs.week < bw_home.bye_week THEN bw_home.bye_week - gs.week
                WHEN gs.week > bw_home.bye_week THEN -(gs.week - bw_home.bye_week)
                ELSE 0
            END
            FROM stats.byeweek bw_home 
            WHERE bw_home.season = gs.season AND bw_home.teamid = gs.hometeamid
        ),
        awayteam_weeks_from_bye = (
            SELECT CASE 
                WHEN bw_away.bye_week IS NULL THEN NULL
                WHEN gs.week < bw_away.bye_week THEN bw_away.bye_week - gs.week
                WHEN gs.week > bw_away.bye_week THEN -(gs.week - bw_away.bye_week)
                ELSE 0
            END
            FROM stats.byeweek bw_away 
            WHERE bw_away.season = gs.season AND bw_away.teamid = gs.awayteamid
        )
    WHERE gs.season = :season;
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
            hometeamid, awayteamid
        FROM stats.gamesummary 
        WHERE season = :season AND week = 1 AND (hometeamid = 'NOR' OR awayteamid = 'NOR')
        """)
        
        post_result = connection.execute(post_check, {"season": season}).fetchone()
        if post_result:
            logger.info(f"IMMEDIATELY AFTER UPDATE - NOR ({post_result[1]}): weeks_from_bye={post_result[0]} in {post_result[2]} vs {post_result[3]}")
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
        FROM stats.gamesummary 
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
def backfill_weeks_from_bye_all():
    """Backfill weeks_from_bye for all seasons"""
    logger = get_run_logger()
    
    # Connect to database
    engine = get_connection()
    if engine is None:
        raise Exception("Unable to connect to the database.")
    
    logger.info("NFL Weeks From Bye Backfill Process")
    logger.info(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    overall_start = time.time()
    
    # Define season range
    seasons = range(2004, 2025)  # Adjust as needed
    
    total_updated = 0
    successful_seasons = 0
    error_log = []
    
    try:
        with engine.begin() as connection:
            
            for season in seasons:
                try:
                    season_start = time.time()
                    
                    updated_count = update_weeks_from_bye_season(season, connection)
                    total_updated += updated_count
                    successful_seasons += 1
                    
                    season_time = time.time() - season_start
                    logger.info(f"✅ Season {season} complete! ({updated_count} games, {season_time:.1f}s)")
                    
                except Exception as e:
                    error_msg = f"Season {season}: {str(e)}"
                    error_log.append(error_msg)
                    logger.error(f"Failed to process {error_msg}")
                    logger.info(f"❌ Season {season} failed: {e}")
            
            # Final summary
            overall_time = time.time() - overall_start
            logger.info("🎉 BACKFILL COMPLETE!")
            logger.info(f"Successful Seasons: {successful_seasons}/{len(seasons)}")
            logger.info(f"Total Games Updated: {total_updated:,}")
            logger.info(f"Total Time: {overall_time/60:.1f} minutes")
            
            if error_log:
                logger.info("ERRORS ENCOUNTERED:")
                for error in error_log:
                    logger.info(f"  - {error}")

    except Exception as main_error:
        logger.error(f"Main process error: {main_error}")
        raise

@task(cache_policy=None)
def backfill_single_season(season: int):
    """Backfill weeks_from_bye for a single season (for testing)"""
    logger = get_run_logger()
    
    engine = get_connection()
    if engine is None:
        raise Exception("Unable to connect to the database.")
    
    logger.info(f"Processing Single Season: {season}")
    
    try:
        with engine.begin() as connection:
            updated_count = update_weeks_from_bye_season(season, connection)
            logger.info(f"✅ Season {season} complete! Updated {updated_count} games")
            
    except Exception as e:
        logger.error(f"Error processing season {season}: {e}")
        raise

@task(cache_policy=None)
def verify_results(season: int):
    """Verify the results for a specific season"""
    logger = get_run_logger()
    
    engine = get_connection()
    if engine is None:
        raise Exception("Unable to connect to the database.")
    
    verify_sql = text("""
    SELECT 
        week,
        hometeamid,
        awayteamid,
        hometeam_weeks_from_bye,
        awayteam_weeks_from_bye
    FROM stats.gamesummary 
    WHERE season = :season
    ORDER BY week
    LIMIT 10;
    """)
    
    try:
        with engine.begin() as connection:
            result = connection.execute(verify_sql, {"season": season})
            
            logger.info(f"Sample results for season {season}:")
            logger.info("Week | Home Team | Home W+/- | Away Team | Away W+/-")
            logger.info("-" * 55)
            
            for row in result:
                logger.info(f"{row[0]:4} | {row[1]:9} | {row[3]:8} | {row[2]:9} | {row[4]:8}")
                
    except Exception as e:
        logger.error(f"Error verifying results: {e}")
        raise

# ============================================================================
# FLOWS (your main functions with @flow decorator)
# ============================================================================

@flow(name="nfl-weeks-from-bye-backfill")
def main():
    """Main function - choose your processing option"""
    
    # Option 1: Process all seasons
    # backfill_weeks_from_bye_all()
    
    # Option 2: Process single season for testing  
    backfill_single_season(2025)
    
    # Option 3: Verify results
    # verify_results(2023)

if __name__ == "__main__":
    main()