import pandas as pd
import re
import uuid
from typing import List, Dict, Tuple
from collections import defaultdict
import unicodedata
from sqlalchemy import create_engine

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

def clean_text_for_db(text: str) -> str:
    """
    Clean text to handle UTF-8 encoding issues and special characters.
    """
    if text is None:
        return None
    
    # Convert to string and strip whitespace
    text = str(text).strip()
    
    # Handle empty strings
    if not text:
        return text
    
    try:
        # Normalize unicode characters (convert accented characters to ASCII equivalents)
        text = unicodedata.normalize('NFKD', text)
        
        # Encode to ASCII, ignoring non-ASCII characters, then decode back to string
        text = text.encode('ascii', 'ignore').decode('ascii')
        
        # Remove any remaining problematic characters
        text = re.sub(r'[^\w\s\-\.\']', '', text)
        
        # Clean up extra whitespace
        text = ' '.join(text.split())
        
        return text
        
    except Exception as e:
        print(f"⚠️  Warning: Could not clean text '{text}': {e}")
        # Fallback: return a safe version
        return re.sub(r'[^\w\s]', '', str(text))

def normalize_position_group(position: str) -> str:
    """
    Enhanced NFL position grouping system with UTF-8 safety.
    """
    if position is None:
        return 'UNKNOWN'
    
    # Clean and normalize input with UTF-8 safety
    pos = clean_text_for_db(str(position)).upper().strip()
    
    # Handle empty/invalid positions and obvious data corruption
    if pos == '' or pos in ['NONE', 'NULL', '`']:
        return 'UNKNOWN'
    
    # Handle jersey numbers and numeric corruption
    if pos in ['63', '33', '2', '0'] or pos.isdigit():
        return 'UNKNOWN'
    
    # ========== QUARTERBACK ==========
    if pos in ['QB']:
        return 'QB'
    
    # ========== RUNNING BACKS & FULLBACKS ==========
    if pos in [
        'RB', 'HB', 'FB', 'H-B', 'TB',           # Traditional positions
        'H',                                      # H-back
        'RB/W', 'RB/F', 'RB/WR', 'RB/FB',       # Hybrid RBs
        'FB/RB'                                   # FB variants
    ]:
        return 'RB'
    
    # ========== WIDE RECEIVERS ==========
    if pos in [
        'WR', 'FL', 'SE', 'WE',                  # Traditional WR positions
        'LWR', 'RWR', 'X-WR',                    # Positional WRs
        'F',                                      # Flanker
        'WR/R', 'WR/RS', 'WR/PR', 'WR W'        # WR with return duties
    ]:
        return 'WR'
    
    # ========== TIGHT ENDS ==========
    if pos in [
        'TE', 'TED',                             # Standard tight ends
        'TE/D', 'TE/F', 'TE/W'                  # TE variants
    ]:
        return 'TE'
    
    # ========== OFFENSIVE LINE ==========
    if pos in [
        # Centers
        'C', 'C C',                             # Center positions
        # Guards  
        'G', 'LG', 'RG', 'OG',                  # Guard positions
        # Tackles
        'T', 'LT', 'RT', 'OT', 'LOT', 'ROT',   # Tackle positions
        # Generic and hybrid OL
        'OL',                                    # Generic offensive line
        'C/G', 'G/C', 'G/T', 'T/G', 'G/OT', 'OT/G'  # Hybrid line positions
    ]:
        return 'OL'
    
    # ========== DEFENSIVE LINE ==========
    if pos in [
        # Defensive Ends
        'DE', 'LDE', 'RDE', 'END', 'RE', 'OE',  # End positions
        # Defensive Tackles
        'DT', 'LDT', 'RDT', 'NT', 'NG', 'NE',  # Tackle/Nose positions
        # Generic and hybrid DL
        'DL',                                    # Generic defensive line
        'DT/D', 'DE/L', 'DE/D', 'DE D',        # DE variants
        'DE/DT', 'DT/DE', 'DE/NT', 'DE/LB'     # Hybrid positions
    ]:
        return 'DL'
    
    # ========== LINEBACKERS ==========
    if pos in [
        # Generic linebackers
        'LB', 'OLB', 'ILB', 'MLB',              # Basic LB positions
        # Positional linebackers  
        'SLB', 'WLB', 'LLB', 'RLB',             # Side-specific LBs
        'LOLB', 'ROLB', 'LILB', 'RILB',         # Left/Right specific
        # Named linebacker positions
        'WILL', 'WIL', 'SAM', 'MIKE',          # Traditional LB names
        'JACK', 'RUSH',                          # Modern LB roles
        # Hybrid and specialized LBs
        'BLB', 'JLB', 'MOLB', 'MILB',          # Specialized LBs
        'LB/F', 'LB/D', 'LB/DE', 'LB/S', 'LB/FB'  # Hybrid LBs
    ]:
        return 'LB'
    
    # ========== DEFENSIVE BACKS ==========
    if pos in [
        # Cornerbacks
        'CB', 'LCB', 'RCB', 'NCB', 'NB',       # Standard corners
        'XCB', 'MCB', '3CB', 'SCB',             # Specialized corners
        'WC', 'RC',                              # Weak/Right corners
        # Safeties
        'S', 'FS', 'SS', 'SAF',                # Safety positions
        # Generic and specialized DBs
        'DB', 'LDB', 'NDB', 'XDB',             # Generic/specialized DBs
        'DS',                                    # Defensive specialist
        # Hybrid DBs
        'CB/R', 'CB/RS', 'CB-KR',              # CB with return duties
        'DB/L', 'DB/LB',                        # DB/LB hybrids
        'ROV'                                    # Rover (safety/LB hybrid)
    ]:
        return 'DB'
    
    # ========== SPECIAL TEAMS ==========
    if pos in ['K', 'K/P']:
        return 'K'
    
    if pos in ['P']:
        return 'P'
    
    if pos in ['LS']:
        return 'LS'
    
    # ========== UTILITY/HYBRID PLAYERS ==========
    if pos in [
        'UT',                                    # Utility player
        'FB/D', 'FB/T', 'FB/R', 'FB/TE', 'FB/DL'  # Fullback hybrids
    ]:
        return 'UTIL'
    
    # ========== DATA CORRUPTION & FIXES ==========
    corrupted_fixes = {
        'RE R': 'DL',      # Corrupted Right End
        "FB'": 'RB',       # Corrupted Fullback  
        '0LB': 'LB',       # Corrupted Outside Linebacker
        'ILBV': 'LB',      # Corrupted Inside Linebacker
        'NLB': 'LB',       # Corrupted Linebacker
        'ILN': 'LB'        # Corrupted Inside Linebacker
    }
    
    if pos in corrupted_fixes:
        return corrupted_fixes[pos]
    
    # ========== UNCLEAR/LEGACY ABBREVIATIONS ==========
    if pos in ['OC', 'MO', 'TR', 'XS', 'FSW']:
        return 'OTHER'
    
    # ========== FUTURE-PROOFING: PATTERN MATCHING ==========
    
    # Handle slash combinations (hybrid positions)
    if '/' in pos:
        parts = pos.split('/')
        primary_pos = parts[0].strip()
        
        # Recursively check the primary position
        primary_group = normalize_position_group(primary_pos)
        if primary_group != 'UNKNOWN':
            return primary_group
    
    # Pattern matching for new position variants
    if 'QB' in pos or 'QUARTER' in pos:
        return 'QB'
    
    if any(x in pos for x in ['RB', 'RUNNING', 'BACK', 'HB', 'HALF']):
        if not any(x in pos for x in ['CORNER', 'SAFETY', 'DEFENSIVE']):
            return 'RB'
    
    if any(x in pos for x in ['WR', 'WIDE', 'RECEIVER', 'SPLIT', 'FLANKER']):
        return 'WR'
    
    if any(x in pos for x in ['TE', 'TIGHT']) and 'END' in pos:
        return 'TE'
    
    if any(x in pos for x in ['KICK', 'PLACE']):
        return 'K'
    
    if any(x in pos for x in ['PUNT', 'PUNTER']):
        return 'P'
    
    if any(x in pos for x in ['LONG', 'SNAP']):
        return 'LS'
    
    if any(x in pos for x in ['LINE', 'GUARD', 'TACKLE', 'CENTER']):
        if not any(x in pos for x in ['DEFENSIVE', 'DEFENSE', 'BACK']):
            return 'OL'
    
    if any(x in pos for x in ['DEFENSIVE', 'DEFENSE']) and any(x in pos for x in ['LINE', 'END', 'TACKLE']):
        return 'DL'
    
    if any(x in pos for x in ['LINEBACKER', 'BACKER']):
        return 'LB'
    
    if any(x in pos for x in ['CORNER', 'SAFETY', 'DEFENSIVE']) and any(x in pos for x in ['BACK', 'DB']):
        return 'DB'
    
    # ========== TRULY UNKNOWN ==========
    print(f"⚠️  Unknown position encountered: '{pos}' - assigning to OTHER")
    return 'OTHER'

def generate_player_uuid_enhanced(player_name: str, first_team: str, first_season: int, position: str) -> str:
    """
    Generate enhanced UUID with UTF-8 safety.
    """
    # Handle player name with UTF-8 cleaning
    if player_name is None or str(player_name).strip() == '' or str(player_name).strip().upper() in ['NONE', 'NULL']:
        clean_name = "UNKNOWN_PLAYER"
    else:
        clean_name = clean_text_for_db(str(player_name)).upper()
    
    # Handle first team with UTF-8 cleaning
    if first_team is None or str(first_team).strip() == '' or str(first_team).strip().upper() in ['NONE', 'NULL']:
        clean_team = "UNKNOWN_TEAM"
    else:
        clean_team = clean_text_for_db(str(first_team)).upper()
    
    # Handle first season
    if first_season is None:
        clean_season = "UNKNOWN_SEASON"
    else:
        clean_season = str(int(first_season))
    
    # Get position group
    position_group = normalize_position_group(position)
    
    # Create unique string combining all identifiers
    unique_string = f"{clean_name}_{clean_team}_{clean_season}_{position_group}"
    
    # Generate deterministic UUID using namespace
    namespace = uuid.NAMESPACE_DNS
    player_uuid = uuid.uuid5(namespace, unique_string)
    
    return str(player_uuid)

def separate_same_name_players(df):
    """
    Separate same-name players with UTF-8 safety.
    """
    print("   🧬 Separating same-name players by position/team/era patterns...")
    
    # Clean player names first
    df['player'] = df['player'].apply(clean_text_for_db)
    
    # Find players with multiple records
    name_counts = df['player'].value_counts()
    multiple_records = name_counts[name_counts > 1]
    
    print(f"      Found {len(multiple_records)} players with multiple records")
    
    separated_records = []
    
    for player_name in df['player'].unique():
        if pd.isna(player_name) or player_name == '':
            continue
            
        player_records = df[df['player'] == player_name].copy()
        
        if len(player_records) == 1:
            # Single record, no separation needed
            separated_records.extend(player_records.to_dict('records'))
            continue
        
        if player_name in multiple_records.index:
            print(f"         🔍 Analyzing {player_name}: {len(player_records)} records")
            
            # Sort by season and week for chronological analysis
            player_records = player_records.sort_values(['season', 'start_week'])
            
            # Group by position group to identify potential different players
            position_groups = {}
            for _, record in player_records.iterrows():
                pos_group = normalize_position_group(record['pos'])
                if pos_group not in position_groups:
                    position_groups[pos_group] = []
                position_groups[pos_group].append(record)
            
            # If multiple position groups, likely different players
            if len(position_groups) > 1:
                print(f"            🆔 Multiple position groups found: {list(position_groups.keys())}")
                
                # Create separate player identities for each position group
                for pos_group, records in position_groups.items():
                    records_df = pd.DataFrame(records)
                    
                    # Find the actual first appearance for this position group
                    first_record = records_df.iloc[0]
                    first_team = first_record['teamid']
                    first_season = first_record['season']
                    first_position = first_record['pos']
                    
                    # Generate UUID for this specific player identity
                    player_uuid = generate_player_uuid_enhanced(
                        player_name, first_team, first_season, first_position
                    )
                    
                    # Add metadata to all records for this player identity
                    for record in records:
                        record_dict = record.to_dict() if hasattr(record, 'to_dict') else record
                        record_dict['playerid'] = player_uuid
                        record_dict['first_team'] = first_team
                        record_dict['first_season'] = first_season
                        record_dict['first_position'] = first_position
                        separated_records.append(record_dict)
                    
                    print(f"               {pos_group}: {first_team} {first_season} → {player_uuid[:8]}...")
            
            else:
                # Single position group - likely same player across teams/seasons
                records_df = pd.DataFrame([r.to_dict() if hasattr(r, 'to_dict') else r for r in player_records.itertuples()])
                
                # Check for multiple distinct career periods
                seasons = sorted(records_df['season'].unique())
                teams = records_df['teamid'].unique()
                
                # Look for large gaps in career (>3 years) that might indicate different players
                career_gaps = []
                for i in range(1, len(seasons)):
                    gap = seasons[i] - seasons[i-1]
                    if gap > 3:
                        career_gaps.append((seasons[i-1], seasons[i]))
                
                if career_gaps and len(teams) > 1:
                    print(f"            ⚠️  Suspicious career gaps detected: {career_gaps}")
                    
                    # Split at career gaps
                    split_points = [gap[1] for gap in career_gaps]
                    
                    current_group = []
                    groups = []
                    
                    for _, record in records_df.iterrows():
                        if record['season'] in split_points and current_group:
                            groups.append(current_group)
                            current_group = [record]
                        else:
                            current_group.append(record)
                    
                    if current_group:
                        groups.append(current_group)
                    
                    # Create separate identities for each group
                    for i, group in enumerate(groups):
                        group_df = pd.DataFrame(group)
                        first_record = group_df.iloc[0]
                        first_team = first_record['teamid']
                        first_season = first_record['season']
                        first_position = first_record['pos']
                        
                        player_uuid = generate_player_uuid_enhanced(
                            player_name, first_team, first_season, first_position
                        )
                        
                        for record in group:
                            record['playerid'] = player_uuid
                            record['first_team'] = first_team
                            record['first_season'] = first_season
                            record['first_position'] = first_position
                            separated_records.append(record)
                        
                        print(f"               Career #{i+1}: {first_team} {first_season} → {player_uuid[:8]}...")
                
                else:
                    # Normal single player career
                    first_record = player_records.iloc[0]
                    first_team = first_record['teamid']
                    first_season = first_record['season']
                    first_position = first_record['pos']
                    
                    player_uuid = generate_player_uuid_enhanced(
                        player_name, first_team, first_season, first_position
                    )
                    
                    for _, record in player_records.iterrows():
                        record_dict = record.to_dict()
                        record_dict['playerid'] = player_uuid
                        record_dict['first_team'] = first_team
                        record_dict['first_season'] = first_season
                        record_dict['first_position'] = first_position
                        separated_records.append(record_dict)
                    
                    print(f"            ✅ Single player: {first_team} {first_season} → {player_uuid[:8]}...")
        else:
            # Single record player
            record = player_records.iloc[0]
            first_team = record['teamid']
            first_season = record['season']
            first_position = record['pos']
            
            player_uuid = generate_player_uuid_enhanced(
                player_name, first_team, first_season, first_position
            )
            
            record_dict = record.to_dict()
            record_dict['playerid'] = player_uuid
            record_dict['first_team'] = first_team
            record_dict['first_season'] = first_season
            record_dict['first_position'] = first_position
            separated_records.append(record_dict)
    
    # Convert back to DataFrame
    df_separated = pd.DataFrame(separated_records)
    
    unique_players_before = df['player'].nunique()
    unique_playerids_after = df_separated['playerid'].nunique()
    
    print(f"      ✅ Separation complete:")
    print(f"         Before: {unique_players_before} unique names")
    print(f"         After: {unique_playerids_after} unique player identities")
    print(f"         Separated: {unique_playerids_after - unique_players_before} additional players")
    
    return df_separated

def get_existing_player_mappings() -> Dict[str, Dict]:
    """
    Get existing player mappings from database for incremental processing.
    Returns mapping of player_name -> {playerid, first_team, first_season, first_position}
    """
    try:
        # Get existing players with their first appearance data
        query = """
        SELECT DISTINCT 
            p.playername,
            p.playerid,
            p.first_season,
            ph.teamid as first_team,
            ph.position as first_position
        FROM stats.player p
        JOIN stats.playerhistory ph ON p.playerid = ph.playerid
        WHERE ph.season = p.first_season
        ORDER BY p.playername, p.first_season
        """
        result = pd.read_sql(query, engine)
        
        # Convert to nested dictionary for fast lookups
        mappings = {}
        for _, row in result.iterrows():
            player_name = row['playername']
            
            # For players with multiple identities, store all of them
            if player_name not in mappings:
                mappings[player_name] = []
            
            mappings[player_name].append({
                'playerid': row['playerid'],
                'first_team': row['first_team'],
                'first_season': row['first_season'],
                'first_position': row['first_position']
            })
        
        print(f"   📋 Loaded {len(mappings)} existing player names with {sum(len(v) for v in mappings.values())} total identities")
        return mappings
        
    except Exception as e:
        print(f"   ⚠️  Could not load existing player mappings: {e}")
        return {}

def match_player_to_existing_identity(player_name: str, current_team: str, current_position: str, 
                                     current_season: int, existing_mappings: Dict) -> str:
    """
    Try to match a player to an existing identity, or create new one if truly new player.
    """
    
    if player_name not in existing_mappings:
        # Completely new player name - generate new UUID
        return generate_player_uuid_enhanced(player_name, current_team, current_season, current_position)
    
    existing_identities = existing_mappings[player_name]
    
    # If only one existing identity, check if it's compatible
    if len(existing_identities) == 1:
        existing = existing_identities[0]
        
        # Check position compatibility
        existing_pos_group = normalize_position_group(existing['first_position'])
        current_pos_group = normalize_position_group(current_position)
        
        # If positions are compatible, reuse existing playerid
        if existing_pos_group == current_pos_group:
            print(f"      ✅ Matched {player_name} to existing identity: {existing['playerid'][:8]}... ({existing_pos_group})")
            return existing['playerid']
        else:
            # Different position - new player with same name
            print(f"      🆔 New {player_name} identity: {current_pos_group} (existing: {existing_pos_group})")
            return generate_player_uuid_enhanced(player_name, current_team, current_season, current_position)
    
    # Multiple existing identities - find best match
    best_match = None
    best_score = -1
    
    for existing in existing_identities:
        score = 0
        existing_pos_group = normalize_position_group(existing['first_position'])
        current_pos_group = normalize_position_group(current_position)
        
        # Position match is most important
        if existing_pos_group == current_pos_group:
            score += 100
        
        # Team match is secondary
        if existing['first_team'] == current_team:
            score += 10
        
        # Recent players more likely to continue
        if existing['first_season'] >= 2020:
            score += 5
        
        if score > best_score:
            best_score = score
            best_match = existing
    
    # If we found a good match (at least position compatibility), use it
    if best_match and best_score >= 100:
        print(f"      ✅ Matched {player_name} to existing identity: {best_match['playerid'][:8]}... (score: {best_score})")
        return best_match['playerid']
    else:
        # No good match - create new identity
        print(f"      🆔 New {player_name} identity: no compatible existing identity found")
        return generate_player_uuid_enhanced(player_name, current_team, current_season, current_position)

def separate_same_name_players_incremental(df, existing_mappings: Dict):
    """
    Enhanced version for incremental processing that reuses existing playerids.
    """
    print("   🧬 Separating same-name players (INCREMENTAL MODE - Reusing existing IDs)...")
    
    # Clean player names first
    df['player'] = df['player'].apply(clean_text_for_db)
    
    separated_records = []
    
    for player_name in df['player'].unique():
        if pd.isna(player_name) or player_name == '':
            continue
            
        player_records = df[df['player'] == player_name].copy()
        
        if len(player_records) == 1:
            # Single record - try to match to existing player
            record = player_records.iloc[0]
            
            playerid = match_player_to_existing_identity(
                player_name, record['teamid'], record['pos'], record['season'], existing_mappings
            )
            
            record_dict = record.to_dict()
            record_dict['playerid'] = playerid
            separated_records.append(record_dict)
            continue
        
        # Multiple records for same name in new data
        print(f"         🔍 Analyzing {player_name}: {len(player_records)} records in new data")
        
        # Sort by season and week for chronological analysis
        player_records = player_records.sort_values(['season', 'start_week'])
        
        # Group by position group to identify potential different players
        position_groups = {}
        for _, record in player_records.iterrows():
            pos_group = normalize_position_group(record['pos'])
            if pos_group not in position_groups:
                position_groups[pos_group] = []
            position_groups[pos_group].append(record)
        
        # For each position group, try to match to existing or create new
        for pos_group, records in position_groups.items():
            records_df = pd.DataFrame(records)
            
            # Use first record to determine identity
            first_record = records_df.iloc[0]
            
            playerid = match_player_to_existing_identity(
                player_name, first_record['teamid'], first_record['pos'], 
                first_record['season'], existing_mappings
            )
            
            # Apply same playerid to all records in this position group
            for record in records:
                record_dict = record.to_dict() if hasattr(record, 'to_dict') else record
                record_dict['playerid'] = playerid
                separated_records.append(record_dict)
            
            print(f"               {pos_group}: → {playerid[:8]}...")
    
    # Convert back to DataFrame
    df_separated = pd.DataFrame(separated_records)
    
    unique_players_before = df['player'].nunique()
    unique_playerids_after = df_separated['playerid'].nunique()
    
    print(f"      ✅ Incremental separation complete:")
    print(f"         Players in new data: {unique_players_before}")
    print(f"         Final playerids: {unique_playerids_after}")
    
    return df_separated

def calculate_first_appearances_fixed(df, mode='REBUILD'):
    """
    ENHANCED VERSION: Handles both REBUILD and INCREMENTAL modes.
    """
    if mode == 'INCREMENTAL':
        print("   🔍 Calculating first appearances (INCREMENTAL MODE - Reusing existing IDs)...")
        existing_mappings = get_existing_player_mappings()
        df_separated = separate_same_name_players_incremental(df, existing_mappings)
    else:
        print("   🔍 Calculating first appearances (REBUILD MODE - Creating all new IDs)...")
        df_separated = separate_same_name_players(df)
    
    # Verification
    print("   📊 Verifying separation results...")
    
    playerid_names = df_separated.groupby('playerid')['player'].nunique()
    multi_name_playerids = playerid_names[playerid_names > 1]
    
    if len(multi_name_playerids) > 0:
        print(f"   ❌ ERROR: Found {len(multi_name_playerids)} playerids with multiple names!")
        for playerid, count in multi_name_playerids.head().items():
            names = df_separated[df_separated['playerid'] == playerid]['player'].unique()
            print(f"      {playerid}: {names}")
        raise ValueError("Player separation failed - playerids have multiple names")
    
    print(f"   ✅ Separation verification passed: {df_separated['playerid'].nunique()} unique playerids")
    
    return df_separated

def detect_trades(player_data: pd.DataFrame) -> pd.DataFrame:
    """
    Detect trades by finding team changes between consecutive weeks.
    """
    # Sort by playerid, season, week to ensure proper chronological order
    player_data = player_data.sort_values(['playerid', 'season', 'week'])
    
    # Add previous team column
    player_data['prev_teamid'] = player_data.groupby(['playerid', 'season'])['teamid'].shift(1)
    
    # Detect team changes (trade = team different from previous week)
    player_data['is_trade'] = (
        (player_data['teamid'] != player_data['prev_teamid']) & 
        (player_data['prev_teamid'].notna())
    )
    
    return player_data

def safe_mode_position(x):
    """Safely get the most common position, handling edge cases."""
    if x.empty:
        return "UNKNOWN"
    
    # Get mode (most frequent value)
    mode_result = x.mode()
    
    if len(mode_result) == 0:
        # No mode found (shouldn't happen but just in case)
        return "UNKNOWN"
    else:
        # Return first mode value
        return mode_result.iloc[0]

def get_playoff_start_week(season: int) -> int:
    """
    Get the playoff start week based on NFL era.
    """
    if season <= 2020:
        return 18  # Playoffs start Week 18
    else:
        return 19  # Playoffs start Week 19 (2021+)

def categorize_game_type(week: int, season: int) -> str:
    """
    Categorize a week as regular season or playoff.
    """
    playoff_start = get_playoff_start_week(season)
    return 'playoff' if week >= playoff_start else 'regular'

def calculate_player_history(season_range: List[int], mode: str = 'REBUILD') -> pd.DataFrame:
    """
    Calculate player history records with mode-aware processing.
    """
    all_player_history = []
    # STEP 1: Collect ALL data first to calculate first appearances
    print(f"\n🔍 Step 1: Collecting data for {mode} mode...")
    all_raw_data = []
    for season in season_range:
        print(f"   Reading Season {season}...")
        is_modern_era = season >= 2012
        if is_modern_era:
            snapcounts_query = f"""
            SELECT player, pos, teamid, week, season, gamesummaryid,
                   COALESCE(off_num, 0) as off_num,
                   COALESCE(def_num, 0) as def_num, 
                   COALESCE(st_num, 0) as st_num
            FROM stats.snapcounts 
            WHERE season = {season}
            ORDER BY player, week;
            """
            df = pd.read_sql(snapcounts_query, engine)
            if not df.empty:
                df['start_week'] = df['week']
                all_raw_data.append(df)
        else:
            starters_query = f"""
            SELECT DISTINCT player, pos, teamid, week, season, gamesummaryid
            FROM stats.starters 
            WHERE season = {season}
            ORDER BY player, week;
            """
            df = pd.read_sql(starters_query, engine)
            if not df.empty:
                df['start_week'] = df['week']
                all_raw_data.append(df)
    if not all_raw_data:
        print("❌ No data found for any season")
        return pd.DataFrame()
    combined_df = pd.concat(all_raw_data, ignore_index=True)
    print(f"   📊 Combined {len(combined_df)} total records")
    combined_df = calculate_first_appearances_fixed(combined_df, mode)
    # STEP 2: Process each season with corrected player identification
    print(f"\n🏈 Step 2: Processing each season with {mode} logic...")
    for season in season_range:
        print(f"\n🏈 Processing Season {season}...")
        is_modern_era = season >= 2012
        df = combined_df[combined_df['season'] == season].copy()
        if df.empty:
            print(f"⚠️  No data found for season {season}")
            continue
        print(f"   Found {len(df)} records")
        if is_modern_era:
            print(f"   📊 Modern era - using snapcounts data")
            starters_query = f"""
            SELECT DISTINCT player, pos, teamid, week, season, gamesummaryid
            FROM stats.starters 
            WHERE season = {season}
            ORDER BY player, week;
            """
            starters_df = pd.read_sql(starters_query, engine)
            # Map starters to playerids using the separated data
            if not starters_df.empty:
                player_mapping = df.groupby('player')['playerid'].first().to_dict()
                def map_starter_playerid(row):
                    player_name = row['player']
                    if player_name in player_mapping:
                        return player_mapping[player_name]
                    else:
                        return generate_player_uuid_enhanced(
                            player_name, row['teamid'], season, row['pos']
                        )
                starters_df['playerid'] = starters_df.apply(map_starter_playerid, axis=1)
            print(f"   Found {len(starters_df)} starter records")
            data_source = 'SNAPCOUNTS'
            df['total_snaps'] = df['off_num'] + df['def_num'] + df['st_num']
        else:
            print(f"   📋 Legacy era - using starters data only")
            starters_df = df.copy()
            data_source = 'STARTERS_ONLY'
            df['total_snaps'] = 0
        df = detect_trades(df)
        df['game_type'] = df['week'].apply(lambda w: categorize_game_type(w, season))
        player_teams = df.groupby(['playerid', 'player', 'season', 'teamid']).agg({
            'week': ['min', 'max'],
            'is_trade': 'any',
            'pos': safe_mode_position,
            'total_snaps': 'sum'
        }).reset_index()
        player_teams.columns = ['playerid', 'player_name', 'season', 'teamid', 'start_week', 'end_week', 'had_trade', 'position', 'total_snaps']
        trade_weeks = df[df['is_trade']].groupby(['playerid', 'season', 'teamid'])['week'].min().reset_index()
        trade_weeks.columns = ['playerid', 'season', 'teamid', 'trade_week']
        player_teams = player_teams.merge(trade_weeks, on=['playerid', 'season', 'teamid'], how='left')
        for idx, row in player_teams.iterrows():
            playerid = row['playerid']
            teamid = row['teamid']
            start_week = row['start_week']
            end_week = row['end_week']
            player_games = df[
                (df['playerid'] == playerid) & 
                (df['teamid'].astype(str) == str(teamid)) &
                (df['week'] >= start_week) &
                (df['week'] <= end_week)
            ]
            regular_games_played = len(player_games[player_games['game_type'] == 'regular']['gamesummaryid'].unique())
            playoff_games_played = len(player_games[player_games['game_type'] == 'playoff']['gamesummaryid'].unique())
            if is_modern_era and not starters_df.empty:
                player_starts = starters_df[
                    (starters_df['playerid'] == playerid) & 
                    (starters_df['teamid'].astype(str) == str(teamid)) &
                    (starters_df['week'] >= start_week) &
                    (starters_df['week'] <= end_week)
                ].copy()
                if not player_starts.empty:
                    player_starts.loc[:, 'game_type'] = player_starts['week'].apply(lambda w: categorize_game_type(w, season))
                    regular_games_started = len(player_starts[player_starts['game_type'] == 'regular']['gamesummaryid'].unique())
                    playoff_games_started = len(player_starts[player_starts['game_type'] == 'playoff']['gamesummaryid'].unique())
                else:
                    regular_games_started = 0
                    playoff_games_started = 0
            else:
                regular_games_started = regular_games_played
                playoff_games_started = playoff_games_played
            player_teams.loc[idx, 'regular_games_played'] = regular_games_played
            player_teams.loc[idx, 'regular_games_started'] = regular_games_started
            player_teams.loc[idx, 'playoff_games_played'] = playoff_games_played
            player_teams.loc[idx, 'playoff_games_started'] = playoff_games_started
        player_teams['data_source'] = data_source
        all_player_history.extend(player_teams.to_dict('records'))
        print(f"   ✅ Processed {len(player_teams)} player-team records for season {season}")
    return pd.DataFrame(all_player_history)
``` 