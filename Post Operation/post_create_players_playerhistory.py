import pandas as pd
import re
from sqlalchemy import create_engine
from typing import List

# Database connection parameters
DB_PARAMS = {
    "host": "db.dznwitnvhigmzjagvavn.supabase.co",
    "database": "postgres",
    "user": "postgres",
    "password": "Football1!",
    "port": 5432 
}

# SQLAlchemy connection string
CONN_STR = f"postgresql+psycopg2://{DB_PARAMS['user']}:{DB_PARAMS['password']}@{DB_PARAMS['host']}:{DB_PARAMS['port']}/{DB_PARAMS['database']}"
engine = create_engine(CONN_STR)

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
                   COALESCE(off_pct, 0) as off_pct,
                   COALESCE(def_pct, 0) as def_pct,
                   COALESCE(st_pct, 0) as st_pct
            FROM stats.snapcounts 
            WHERE season = {season} AND playerid IS NOT NULL
            ORDER BY playerid, week;
            """
            df = pd.read_sql(snapcounts_query, engine)
            if not df.empty:
                df['data_source'] = 'snapcounts'
                df['total_snaps'] = df['off_num'] + df['def_num'] + df['st_num']
                # Convert percentage strings to floats (remove % sign if present)
                for pct_col in ['off_pct', 'def_pct', 'st_pct']:
                    df[pct_col] = df[pct_col].astype(str).str.replace('%', '').astype(float)
                all_data.append(df)
        else:
            # Use starters for legacy era
            starters_query = f"""
            SELECT playerid, player, pos, teamid, week, season, gamesummaryid
            FROM stats.starters 
            WHERE season = {season} AND playerid IS NOT NULL
            ORDER BY playerid, week;
            """
            df = pd.read_sql(starters_query, engine)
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
    
    # Get the most recent record for each player to determine current status
    player_latest = df.sort_values(['playerid', 'season', 'week']).groupby('playerid').tail(1)
    
    # Get first and last seasons
    player_seasons = df.groupby('playerid')['season'].agg(['min', 'max']).reset_index()
    player_seasons.columns = ['playerid', 'first_season', 'last_season']
    
    # Get most common position for each player
    player_positions = df.groupby('playerid')['position_group'].agg(lambda x: x.mode().iloc[0] if not x.mode().empty else 'UNKNOWN').reset_index()
    player_positions.columns = ['playerid', 'current_position']
    
    # Build player table
    players = player_latest[['playerid', 'player', 'teamid']].copy()
    players.columns = ['playerid', 'playername', 'current_teamid']
    
    # Merge additional info
    players = players.merge(player_seasons, on='playerid')
    players = players.merge(player_positions, on='playerid')
    
    # Determine player status based on last season
    current_year = max(df['season'])
    players['player_status'] = players['last_season'].apply(
        lambda x: 'ACTIVE' if x >= current_year - 1 else 'RETIRED'
    )
    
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
    
    # Calculate games started for modern era (where we have starters data)
    print("   📋 Calculating games started...")
    
    for idx, row in player_history.iterrows():
        playerid = row['playerid']
        teamid = row['teamid']
        season = row['season']
        start_week = row['start_week']
        end_week = row['end_week']
        
        if season >= 2012:
            # Get starter data for this player-team-season
            starters_query = f"""
            SELECT DISTINCT week, gamesummaryid
            FROM stats.starters 
            WHERE playerid = '{playerid}' 
            AND teamid = '{teamid}' 
            AND season = {season}
            AND week BETWEEN {start_week} AND {end_week}
            """
            try:
                starters_df = pd.read_sql(starters_query, engine)
                games_started = len(starters_df)
            except:
                games_started = 0
        else:
            # For legacy era, games played = games started
            games_started = row['games_played']
        
        player_history.loc[idx, 'games_started'] = games_started
    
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
        existing_players = pd.read_sql(query, engine)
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
               avg_off_pct, avg_def_pct, avg_st_pct, games_played, games_started, trade_week, data_source
        FROM stats.playerhistory
        WHERE season IN ({season_list})
        """
        existing_history = pd.read_sql(query, engine)
        print(f"   📚 Found {len(existing_history)} existing player history records for these seasons")
        return existing_history
    except Exception as e:
        print(f"   ⚠️  Could not load existing player history: {e}")
        return pd.DataFrame()

def update_player_table_incremental(new_players: pd.DataFrame, existing_players: pd.DataFrame) -> pd.DataFrame:
    """
    Update player table incrementally - only add new players or update existing ones.
    """
    print("🔄 Updating player table (INCREMENTAL MODE)...")
    
    if existing_players.empty:
        print("   📝 No existing players - treating as full rebuild")
        return new_players
    
    # Find truly new players (playerids not in existing table)
    existing_playerids = set(existing_players['playerid'])
    new_playerids = set(new_players['playerid'])
    
    truly_new_players = new_players[~new_players['playerid'].isin(existing_playerids)]
    existing_players_to_update = new_players[new_players['playerid'].isin(existing_playerids)]
    
    print(f"   🆕 New players to add: {len(truly_new_players)}")
    print(f"   🔄 Existing players to update: {len(existing_players_to_update)}")
    
    # For existing players, update their info (latest team, status, last season)
    updated_players = existing_players.copy()
    
    for _, new_player in existing_players_to_update.iterrows():
        playerid = new_player['playerid']
        
        # Update the existing player record
        mask = updated_players['playerid'] == playerid
        updated_players.loc[mask, 'current_teamid'] = new_player['current_teamid']
        updated_players.loc[mask, 'current_position'] = new_player['current_position']
        updated_players.loc[mask, 'player_status'] = new_player['player_status']
        updated_players.loc[mask, 'last_season'] = new_player['last_season']
        
        # Don't update first_season (keep the original)
    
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
    
    if mode == 'INCREMENTAL':
        # Step 3a: INCREMENTAL MODE - Load existing data and merge
        print(f"\n📋 Loading existing data for incremental update...")
        
        existing_players = get_existing_players()
        existing_history = get_existing_player_history(season_range)
        
        # Update player table incrementally
        final_players, truly_new_players, updated_players = update_player_table_incremental(new_players, existing_players)
        
        # For player history - remove existing records for these seasons, then add new ones
        print(f"\n🔄 Updating player history (replacing data for seasons {min(season_range)}-{max(season_range)})...")
        
        with engine.connect() as conn:
            # Remove existing player history for these seasons
            season_list = ','.join(map(str, season_range))
            delete_query = f"DELETE FROM stats.playerhistory WHERE season IN ({season_list})"
            conn.execute(delete_query)
            conn.commit()
            print(f"   🗑️  Removed existing player history for seasons {min(season_range)}-{max(season_range)}")
        
        # Step 4a: Update database incrementally
        print(f"\n📤 Updating database (INCREMENTAL MODE)...")
        
        # Clear and reload player table
        with engine.connect() as conn:
            conn.execute("DELETE FROM stats.player")
            conn.commit()
        
        final_players.to_sql('player', engine, schema='stats', if_exists='append', index=False)
        print(f"   ✅ Updated player table: {len(truly_new_players)} new, {len(updated_players)} updated")
        
        # Add new player history
        new_player_history.to_sql('playerhistory', engine, schema='stats', if_exists='append', index=False)
        print(f"   ✅ Added {len(new_player_history)} player history records")
        
    else:
        # Step 3b: REBUILD MODE - Clear everything and reload
        print(f"\n🗑️  Clearing existing player tables (REBUILD MODE)...")
        
        with engine.connect() as conn:
            # Clear existing data
            conn.execute("DELETE FROM stats.playerhistory")
            conn.execute("DELETE FROM stats.player")
            conn.commit()
            print("   ✅ Cleared existing data")
        
        # Step 4b: Load new data
        print(f"\n📤 Loading new data to database (REBUILD MODE)...")
        
        # Load players table
        new_players.to_sql('player', engine, schema='stats', if_exists='append', index=False)
        print(f"   ✅ Loaded {len(new_players)} records to stats.player")
        
        # Load player history table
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
    seasons_to_process = list(range(2004, 2025))  # Adjust as needed
    processing_mode = 'REBUILD'  # Change to 'INCREMENTAL' for updates
    
    # For incremental mode, you might want to process only recent seasons:
    # seasons_to_process = [2024]  # Only process new season
    # processing_mode = 'INCREMENTAL'
    
    print("🏈 Starting Player Table Processing...")
    print(f"📅 Seasons: {min(seasons_to_process)}-{max(seasons_to_process)}")
    print(f"🔧 Mode: {processing_mode}")
    
    # Run the processing
    rebuild_player_tables(seasons_to_process, processing_mode)