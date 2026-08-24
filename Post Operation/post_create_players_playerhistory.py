"""
Player History Builder
=======================

This module builds comprehensive player history records from snapcount and
starter data across all seasons. It aggregates player participation data
into a unified playerhistory table.

Features:
    - Collect data from both snapcounts (2012+) and starters (pre-2012) tables
    - Normalize position groups (QB, RB, WR, TE, OL, DL, LB, DB, K, P, LS)
    - Detect mid-season trades by tracking team changes
    - Categorize games as regular season or playoff
    - Calculate total snaps and snap percentages
    - Build unique player records with aggregated statistics

Position Grouping:
    - QB: Quarterback
    - RB: Running backs, fullbacks, halfbacks
    - WR: Wide receivers, flankers, split ends
    - TE: Tight ends
    - OL: All offensive linemen (C, G, T)
    - DL: Defensive linemen (DE, DT, NT)
    - LB: All linebackers (ILB, OLB, MLB)
    - DB: Defensive backs (CB, S, FS, SS)
    - K: Kickers
    - P: Punters
    - LS: Long snappers

Data Sources:
    - stats.snapcounts: Modern era (2012+) with detailed snap counts
    - stats.starters: Legacy era (pre-2012) with starter information only

Usage:
    # Collect and process data
    df = collect_all_player_data(range(2012, 2025))
    df = detect_trades(df)
    player_table = build_player_table(df)
"""

import pandas as pd
import re
from sqlalchemy import create_engine, text
from Utilities.db_utilis import DATABASE_URL
from typing import List

# Fix pandas options tree to avoid iterrows crash path
try:
    _ = pd.get_option("mode.data_manager")
except Exception:
    import pandas._config.config as _pdconf
    _pdconf.reset_option("mode.*")

# Create database engine
engine = create_engine(DATABASE_URL)

# --- helper to read SQL safely with SQLAlchemy 2.x + pandas 2.x ---
def read_sql(query: str) -> pd.DataFrame:
    with engine.connect() as conn:
        return pd.read_sql_query(text(query), conn)

def normalize_position_group(position: str) -> str:
    """
    NFL position grouping system.
    """
    if position is None:
        return 'UNKNOWN'
    
    pos = str(position).upper().strip()
    
    if pos == '' or pos in ['NONE', 'NULL']:
        return 'UNKNOWN'
    
    # ========== QUARTERBACK ==========
    if pos in ['QB']:
        return 'QB'
    
    # ========== RUNNING BACKS & FULLBACKS ==========
    if pos in ['RB', 'HB', 'FB', 'H-B', 'TB', 'H', 'RB/W', 'RB/F', 'RB/WR', 'RB/FB', 'FB/RB']:
        return 'RB'
    
    # ========== WIDE RECEIVERS ==========
    if pos in ['WR', 'FL', 'SE', 'WE', 'LWR', 'RWR', 'X-WR', 'F', 'WR/R', 'WR/RS', 'WR/PR']:
        return 'WR'
    
    # ========== TIGHT ENDS ==========
    if pos in ['TE', 'TED', 'TE/D', 'TE/F', 'TE/W']:
        return 'TE'
    
    # ========== OFFENSIVE LINE ==========
    if pos in ['C', 'G', 'LG', 'RG', 'OG', 'T', 'LT', 'RT', 'OT', 'LOT', 'ROT', 'OL', 'C/G', 'G/C', 'G/T', 'T/G']:
        return 'OL'
    
    # ========== DEFENSIVE LINE ==========
    if pos in ['DE', 'LDE', 'RDE', 'END', 'RE', 'OE', 'DT', 'LDT', 'RDT', 'NT', 'NG', 'NE', 'DL', 'DE/DT', 'DT/DE', 'DE/NT', 'DE/LB']:
        return 'DL'
    
    # ========== LINEBACKERS ==========
    if pos in ['LB', 'OLB', 'ILB', 'MLB', 'SLB', 'WLB', 'LLB', 'RLB', 'LOLB', 'ROLB', 'LILB', 'RILB',
               'WILL', 'WIL', 'SAM', 'MIKE', 'JACK', 'RUSH', 'BLB', 'JLB', 'MOLB', 'MILB', 'LB/F', 'LB/D', 'LB/DE', 'LB/S']:
        return 'LB'
    
    # ========== DEFENSIVE BACKS ==========
    if pos in ['CB', 'LCB', 'RCB', 'NCB', 'NB', 'XCB', 'MCB', '3CB', 'SCB', 'WC', 'RC',
               'S', 'FS', 'SS', 'SAF', 'DB', 'LDB', 'NDB', 'XDB', 'DS', 'CB/R', 'CB/RS', 'CB-KR', 'DB/L', 'DB/LB', 'ROV']:
        return 'DB'
    
    # ========== SPECIAL TEAMS ==========
    if pos in ['K', 'K/P']:
        return 'K'
    
    if pos in ['P']:
        return 'P'
    
    if pos in ['LS']:
        return 'LS'
    
    # ========== DEFAULT ==========
    return 'OTHER'

def get_playoff_start_week(season: int) -> int:
    """Get the playoff start week based on NFL era."""
    if season <= 2020:
        return 18
    else:
        return 19

def categorize_game_type(week: int, season: int) -> str:
    """Categorize a week as regular season or playoff."""
    playoff_start = get_playoff_start_week(season)
    return 'playoff' if week >= playoff_start else 'regular'

def collect_all_player_data(season_range: List[int]) -> pd.DataFrame:
    """
    Collect all player data from starters and snapcounts tables.
    """
    print(f"📊 Collecting player data for seasons {min(season_range)}-{max(season_range)}...")
    
    all_data = []
    
    for season in season_range:
        print(f"   Reading Season {season}...")
        is_modern_era = season >= 2012
        
        if is_modern_era:
            # Use snapcounts as primary source for modern era
            snapcounts_query = f"""
            SELECT playerid, player, pos, teamid, week, season, gamesummaryid,
                   COALESCE(off_num, 0) as off_num,
                   COALESCE(def_num, 0) as def_num, 
                   COALESCE(st_num, 0) as st_num,
                   COALESCE(NULLIF(REPLACE(off_pct::text, '%',''), ''), '0') as off_pct_clean,
                   COALESCE(NULLIF(REPLACE(def_pct::text, '%',''), ''), '0') as def_pct_clean,
                   COALESCE(NULLIF(REPLACE(st_pct::text, '%',''), ''), '0') as st_pct_clean
            FROM stats.snapcounts 
            WHERE season = {season} AND playerid IS NOT NULL
            ORDER BY playerid, week;
            """
            
            try:
                df = read_sql(snapcounts_query)
                
                if not df.empty:
                    df['data_source'] = 'snapcounts'
                    df['total_snaps'] = df['off_num'] + df['def_num'] + df['st_num']
                    
                    # Convert the cleaned percentage strings to floats
                    df['off_pct'] = pd.to_numeric(df['off_pct_clean'], errors='coerce').fillna(0.0)
                    df['def_pct'] = pd.to_numeric(df['def_pct_clean'], errors='coerce').fillna(0.0)
                    df['st_pct'] = pd.to_numeric(df['st_pct_clean'], errors='coerce').fillna(0.0)
                    
                    # Drop the temporary columns
                    df = df.drop(['off_pct_clean', 'def_pct_clean', 'st_pct_clean'], axis=1)
                    
                    all_data.append(df)
            except Exception as e:
                print(f"   ⚠️  Error reading snapcounts for season {season}: {e}")
                continue
                
        else:
            # Use starters for legacy era
            starters_query = f"""
            SELECT playerid, player, pos, teamid, week, season, gamesummaryid
            FROM stats.starters 
            WHERE season = {season} AND playerid IS NOT NULL
            ORDER BY playerid, week;
            """
            
            try:
                df = read_sql(starters_query)
                
                if not df.empty:
                    df['data_source'] = 'starters'
                    df['total_snaps'] = 0
                    df['off_num'] = 0
                    df['def_num'] = 0
                    df['st_num'] = 0
                    df['off_pct'] = 0.0
                    df['def_pct'] = 0.0
                    df['st_pct'] = 0.0
                    all_data.append(df)
            except Exception as e:
                print(f"   ⚠️  Error reading starters for season {season}: {e}")
                continue
    
    if not all_data:
        print("❌ No data found for any season")
        return pd.DataFrame()
    
    combined_df = pd.concat(all_data, ignore_index=True)
    print(f"   📊 Combined {len(combined_df)} total records")
    
    # Add normalized position
    combined_df['position_group'] = combined_df['pos'].apply(normalize_position_group)
    
    # Add game type
    combined_df['game_type'] = combined_df.apply(lambda row: categorize_game_type(row['week'], row['season']), axis=1)
    
    return combined_df

def detect_trades(df: pd.DataFrame) -> pd.DataFrame:
    """
    Detect trades by finding team changes between consecutive weeks.
    """
    # Sort by playerid, season, week
    df = df.sort_values(['playerid', 'season', 'week'])
    
    # Add previous team column
    df['prev_teamid'] = df.groupby(['playerid', 'season'])['teamid'].shift(1)
    
    # Detect team changes (trade = team different from previous week)
    df['is_trade'] = (
        (df['teamid'] != df['prev_teamid']) & 
        (df['prev_teamid'].notna())
    )
    
    return df

def build_player_table(df: pd.DataFrame) -> pd.DataFrame:
    """
    Build the player table with one record per unique playerid.
    """
    print("🏃 Building player table...")

    # Most recent record per player
    player_latest = (
        df.sort_values(['playerid', 'season', 'week'])
          .groupby('playerid')
          .tail(1)
    )

    # First/last seasons
    player_seasons = (
        df.groupby('playerid')['season']
          .agg(['min', 'max'])
          .reset_index()
          .rename(columns={'min': 'first_season', 'max': 'last_season'})
    )

    # Most common position
    player_positions = (
        df.groupby('playerid')['position_group']
          .agg(lambda x: x.mode().iloc[0] if not x.mode().empty else 'UNKNOWN')
          .reset_index()
          .rename(columns={'position_group': 'current_position'})
    )

    # Base table
    players = (
        player_latest[['playerid', 'player', 'teamid']]
        .rename(columns={'player': 'playername', 'teamid': 'current_teamid'})
        .merge(player_seasons, on='playerid')
        .merge(player_positions, on='playerid')
    )

    # Current season snapshot
    current_year = int(df['season'].max())
    active_ids = set(df.loc[df['season'] == current_year, 'playerid'].unique())

    # Status: ACTIVE if they appear in current season; else INACTIVE
    players['player_status'] = players['playerid'].isin(active_ids).map({True: 'ACTIVE', False: 'INACTIVE'})

    print(f"   ✅ Built player table with {len(players)} unique players")
    return players

def build_player_history_table(df: pd.DataFrame) -> pd.DataFrame:
    """
    Build the player history table with one record per player-team-season.
    """
    print("📚 Building player history table...")
    
    # Detect trades first
    df = detect_trades(df)
    
    # Group by player-team-season
    player_team_seasons = df.groupby(['playerid', 'teamid', 'season']).agg({
        'player': 'first',
        'week': ['min', 'max'],
        'position_group': lambda x: x.mode().iloc[0] if not x.mode().empty else 'UNKNOWN',
        'total_snaps': 'sum',
        'off_num': 'sum',
        'def_num': 'sum', 
        'st_num': 'sum',
        'off_pct': 'mean',  # Average percentage across all games
        'def_pct': 'mean',  # Average percentage across all games
        'st_pct': 'mean',   # Average percentage across all games
        'gamesummaryid': 'nunique',
        'data_source': 'first'  # Track whether this is from snapcounts or starters
    }).reset_index()
    
    # Flatten column names
    player_team_seasons.columns = [
        'playerid', 'teamid', 'season', 'playername', 'start_week', 'end_week',
        'position', 'total_snaps', 'total_off_snaps', 'total_def_snaps', 'total_st_snaps',
        'avg_off_pct', 'avg_def_pct', 'avg_st_pct', 'games_played', 'data_source'
    ]
    
    # Find trade weeks for players who were traded TO this team
    trade_data = df[df['is_trade']].groupby(['playerid', 'season', 'teamid'])['week'].min().reset_index()
    trade_data.columns = ['playerid', 'season', 'teamid', 'trade_week']
    
    # Merge trade week info
    player_history = player_team_seasons.merge(
        trade_data, 
        on=['playerid', 'season', 'teamid'], 
        how='left'
    )
    
    print("   📋 Calculating games started...")
    
    # Pull all starters for seasons present in df in ONE query
    seasons = sorted(df['season'].unique().tolist())
    season_list = ",".join(map(str, seasons))
    starters_all = read_sql(f"""
        SELECT playerid, teamid, season, week
        FROM stats.starters
        WHERE season IN ({season_list})
    """)
    starts = (
        starters_all
        .drop_duplicates(['playerid', 'teamid', 'season', 'week'])
        .groupby(['playerid', 'teamid', 'season'])
        .size()
        .reset_index(name='games_started')
    )
    player_history = player_history.merge(starts, on=['playerid', 'teamid', 'season'], how='left')
    player_history['games_started'] = player_history.apply(
        lambda r: r['games_played'] if r['season'] < 2012 or pd.isna(r['games_started']) else r['games_started'],
        axis=1
    )
    
    print(f"   ✅ Built player history table with {len(player_history)} player-team-season records")
    
    return player_history

def get_existing_players() -> pd.DataFrame:
    """
    Get existing players from the database for incremental mode.
    """
    try:
        query = """
        SELECT playerid, playername, current_teamid, current_position, 
               player_status, first_season, last_season
        FROM stats.player
        """
        existing_players = read_sql(query)
        print(f"   📋 Found {len(existing_players)} existing players in database")
        return existing_players
    except Exception as e:
        print(f"   ⚠️  Could not load existing players: {e}")
        return pd.DataFrame()

def get_existing_player_history(season_range: List[int]) -> pd.DataFrame:
    """
    Get existing player history for the seasons being processed.
    """
    try:
        season_list = ','.join(map(str, season_range))
        query = f"""
        SELECT playerid, teamid, season, playername, start_week, end_week,
               position, total_snaps, total_off_snaps, total_def_snaps, total_st_snaps,
               avg_off_pct, avg_deff_pct, avg_st_pct, games_played, games_started, trade_week, data_source
        FROM stats.playerhistory
        WHERE season IN ({season_list})
        """
        existing_history = read_sql(query)
        print(f"   📚 Found {len(existing_history)} existing player history records for these seasons")
        return existing_history
    except Exception as e:
        print(f"   ⚠️  Could not load existing player history: {e}")
        return pd.DataFrame()

def update_player_table_incremental(new_players: pd.DataFrame, existing_players: pd.DataFrame):
    """
    Update player table incrementally - only add new players or update existing ones.
    """
    print("🔄 Updating player table (INCREMENTAL MODE)...")

    if existing_players.empty:
        print("   📝 No existing players - treating as full rebuild")
        return new_players

    existing_playerids = set(existing_players['playerid'])
    truly_new_players = new_players[~new_players['playerid'].isin(existing_playerids)]
    existing_players_to_update = new_players[new_players['playerid'].isin(existing_playerids)]

    updated_players = existing_players.copy()

    # Update the existing player record for those seen this season
    for _, np in existing_players_to_update.iterrows():
        mask = updated_players['playerid'] == np['playerid']
        updated_players.loc[mask, 'current_teamid']   = np['current_teamid']
        updated_players.loc[mask, 'current_position'] = np['current_position']
        updated_players.loc[mask, 'player_status']    = np['player_status']   # from build_player_table
        updated_players.loc[mask, 'last_season']      = np['last_season']
        # keep first_season as-is

    # 🔽 NEW: everyone NOT in this season's new_players becomes INACTIVE
    active_ids_this_run = set(new_players['playerid'])
    flip_inactive_mask = ~updated_players['playerid'].isin(active_ids_this_run)
    updated_players.loc[flip_inactive_mask, 'player_status'] = 'INACTIVE'

    # Add truly new players
    final_players = pd.concat([updated_players, truly_new_players], ignore_index=True)

    return final_players, truly_new_players, existing_players_to_update

def rebuild_player_tables(season_range: List[int], mode: str = 'REBUILD'):
    """
    Main function to rebuild or incrementally update player and playerhistory tables.
    
    Args:
        season_range: List of seasons to process
        mode: 'REBUILD' (clear and rebuild) or 'INCREMENTAL' (add/update only)
    """
    print(f"\n🔄 {mode} MODE - PROCESSING SEASONS {min(season_range)}-{max(season_range)}")
    print("="*70)
    
    # Step 1: Collect all data
    all_data = collect_all_player_data(season_range)
    
    if all_data.empty:
        print("❌ No data to process")
        return
    
    # Step 2: Build player and history tables from new data
    new_players = build_player_table(all_data)
    new_player_history = build_player_history_table(all_data)

    # --- align to DB schema for playerhistory ---
    # 1) rename avg_def_pct -> avg_deff_pct to match DB
    if 'avg_def_pct' in new_player_history.columns:
        new_player_history = new_player_history.rename(columns={'avg_def_pct': 'avg_deff_pct'})
    # 2) cast int columns to nullable Int64 for int4 targets
    int_cols = [
        'season','games_played','games_started','total_snaps',
        'total_off_snaps','total_def_snaps','total_st_snaps',
        'start_week','end_week','trade_week'
    ]
    for c in int_cols:
        if c in new_player_history.columns:
            new_player_history[c] = new_player_history[c].astype('Int64')

    if mode == 'INCREMENTAL':
        # Step 3a: INCREMENTAL MODE - Load existing data and merge
        print(f"\n📋 Loading existing data for incremental update...")
        
        existing_players = get_existing_players()
        existing_history = get_existing_player_history(season_range)
        
        # Update player table incrementally
        final_players, truly_new_players, updated_players = update_player_table_incremental(new_players, existing_players)
        
        # For player history - remove existing records for these seasons, then add new ones
        print(f"\n🔄 Updating player history (replacing data for seasons {min(season_range)}-{max(season_range)})...")
        
        try:
            with engine.connect() as conn:
                # Remove existing player history for these seasons
                season_list = ','.join(map(str, season_range))
                delete_query = f"DELETE FROM stats.playerhistory WHERE season IN ({season_list})"
                conn.execute(text(delete_query))
                conn.commit()
                print(f"   🗑️  Removed existing player history for seasons {min(season_range)}-{max(season_range)}")
        except Exception as e:
            print(f"   ⚠️  Error deleting player history: {e}")
        
        # Step 4a: Update database incrementally
        print(f"\n📤 Updating database (INCREMENTAL MODE)...")
        
        # Clear and reload player table
        try:
            with engine.connect() as conn:
                conn.execute(text("DELETE FROM stats.player"))
                conn.commit()
        except Exception as e:
            print(f"   ⚠️  Error clearing player table: {e}")
        
        final_players.to_sql('player', engine, schema='stats', if_exists='append', index=False)
        print(f"   ✅ Updated player table: {len(truly_new_players)} new, {len(updated_players)} updated")
        
        # Add new player history
        new_player_history.to_sql('playerhistory', engine, schema='stats', if_exists='append', index=False)
        print(f"   ✅ Added {len(new_player_history)} player history records")
        
    else:
        # Step 3b: REBUILD MODE - Clear everything and reload
        print(f"\n🗑️  Clearing existing player tables (REBUILD MODE)...")
        
        try:
            with engine.connect() as conn:
                # Clear existing data
                conn.execute(text("DELETE FROM stats.playerhistory"))
                conn.execute(text("DELETE FROM stats.player"))
                conn.commit()
                print("   ✅ Cleared existing data")
        except Exception as e:
            print(f"   ⚠️  Error clearing tables: {e}")
        
        # Step 4b: Load new data
        print(f"\n📤 Loading new data to database (REBUILD MODE)...")
        
        # Load players table
        new_players.to_sql('player', engine, schema='stats', if_exists='append', index=False)
        print(f"   ✅ Loaded {len(new_players)} records to stats.player")
        
        # Load player history table (after schema alignment above)
        new_player_history.to_sql('playerhistory', engine, schema='stats', if_exists='append', index=False)
        print(f"   ✅ Loaded {len(new_player_history)} records to stats.playerhistory")
    
    print(f"\n🎉 Successfully completed {mode} mode!")
    if mode == 'INCREMENTAL':
        print(f"   New players added: {len(truly_new_players) if 'truly_new_players' in locals() else 0}")
        print(f"   Players updated: {len(updated_players) if 'updated_players' in locals() else 0}")
    else:
        print(f"   Total players: {len(new_players)}")
    print(f"   Player-Team-Season records: {len(new_player_history)}")

if __name__ == "__main__":
    # Configuration
    ##seasons_to_process = list(range(2023, 2025)) # Adjust as needed
    processing_mode = 'INCREMENTAL'  # Change to 'INCREMENTAL' for updates
    
    # For incremental mode, you might want to process only recent seasons:
    seasons_to_process = [2025]  # Only process new season
    # processing_mode = 'INCREMENTAL'
    
    print("🏈 Starting Player Table Processing...")
    print(f"📅 Seasons: {min(seasons_to_process)}-{max(seasons_to_process)}")
    print(f"🔧 Mode: {processing_mode}")
    
    # Run the processing
    rebuild_player_tables(seasons_to_process, processing_mode)