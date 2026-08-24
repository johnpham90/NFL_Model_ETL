"""
NFL Player Props - PlayerID Matcher
Matches players in playerpropline to playerhistory using fuzzy matching
Handles: name changes, suffixes, apostrophes, hyphens, Roman numerals, trades
"""

"""
NFL Player Props - Player ID Matcher
=====================================

This module matches player names in the playerpropline table to player IDs
from the playerhistory table using various matching strategies.

Matching Strategies (in order of precedence):
    1. Exact match - Direct name match with same team and season
    2. Name mapping - Known name changes (e.g., "Darius Leonard" -> "Shaquille Leonard")
    3. Normalized match - After removing suffixes, periods, apostrophes
    4. Fuzzy match (same team) - Using Levenshtein distance for similar names
    5. Cross-team exact - Player traded to different team
    6. Cross-team fuzzy - Player traded with slight name variation

Name Normalization:
    - Remove periods and apostrophes (D.J. Moore -> DJ Moore)
    - Remove hyphens or replace with spaces
    - Remove suffixes (Jr., Sr., II, III, IV, etc.)
    - Lowercase and strip whitespace

Known Name Changes:
    - Darius Leonard -> Shaquille Leonard
    - Robby Anderson -> Robbie Chosen
    - Hollywood Brown -> Marquise Brown
    - And many others...

Usage:
    from playerprop.post_operation_player_prop_playerid import match_playerids
    match_playerids()
"""

import pandas as pd
import psycopg2
from fuzzywuzzy import fuzz
from fuzzywuzzy import process
import re
from Utilities.db_utilis import DB_PARAMS

# ============================================================================
# CONFIGURATION
# ============================================================================

# Manual name mappings for known name changes
NAME_MAPPINGS = {
  'Darius Leonard': 'Shaquille Leonard',
    'Robby Anderson': 'Robbie Chosen',
    'Robbie Anderson': 'Robbie Chosen',
    'Deonte Harris': 'Deonte Harty',
    'Hollywood Brown': 'Marquise Brown',
    'Gabe Davis': 'Gabriel Davis',
    'Joshua Palmer': 'Josh Palmer',
    'Mitch Trubisky': 'Mitchell Trubisky',
    'Dee Eskridge': "D'Wayne Eskridge",    
    'Jon Bostic': 'Jonathan Bostic'
}

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

def normalize_name(name):
    """
    Normalize player name for matching:
    - Remove periods and apostrophes
    - Remove/replace hyphens
    - Remove suffixes (Jr., Sr., II-IX)
    - Strip whitespace, lowercase
    """
    if pd.isna(name):
        return None
    
    # Remove periods and apostrophes
    name = str(name).replace('.', '').replace("'", '')
    
    # Replace hyphens with spaces
    name = name.replace('-', ' ')
    
    # Remove common suffixes including all Roman numerals
    name = re.sub(r'\s+(II|III|IV|V|VI|VII|VIII|IX|Jr\.?|Sr\.?)$', '', name, flags=re.IGNORECASE)
    
    # Clean whitespace and lowercase
    name = ' '.join(name.split()).lower().strip()
    
    return name

def fuzzy_match_name(prop_name, history_names, threshold=85):
    """
    Find best fuzzy match for a player name
    Returns (matched_name, score) or (None, 0) if no good match
    """
    if not prop_name or not history_names:
        return None, 0
    
    # Normalize the prop name
    norm_prop = normalize_name(prop_name)
    
    # Create dict of normalized -> original names
    norm_to_orig = {normalize_name(h): h for h in history_names}
    norm_history = list(norm_to_orig.keys())
    
    # Find best match
    result = process.extractOne(norm_prop, norm_history, scorer=fuzz.ratio)
    
    if result and result[1] >= threshold:
        matched_norm_name = result[0]
        original_name = norm_to_orig[matched_norm_name]
        score = result[1]
        return original_name, score
    
    return None, 0

# Test normalization
print("Testing normalize_name():")
print(f"  'DJ Moore' -> '{normalize_name('DJ Moore')}'")
print(f"  'D.J. Moore' -> '{normalize_name('D.J. Moore')}'")
print(f"  Match: {normalize_name('DJ Moore') == normalize_name('D.J. Moore')}")
print()
# ============================================================================
# MAIN MATCHING LOGIC
# ============================================================================

def match_playerids():
    """Main function to match playerids"""
    
    print("=" * 80)
    print("NFL PLAYER PROPS - PLAYERID MATCHER")
    print("=" * 80)
    
    # Connect to database
    print("\n📊 Connecting to database...")
    conn = psycopg2.connect(**DB_PARAMS)
    cursor = conn.cursor()
    cursor.execute("SET search_path TO stats;")
    
    # Get unmatched props
    print("📂 Loading unmatched props...")
    query_unmatched = """
        SELECT id, player, teamid, season, betting_event, pos
        FROM playerpropline
        WHERE playerid IS NULL
        ORDER BY player, teamid
    """
    df_unmatched = pd.read_sql(query_unmatched, conn)
    total_unmatched = len(df_unmatched)
    print(f"   Found {total_unmatched:,} unmatched props")
    
    if total_unmatched == 0:
        print("\n🎉 All props already matched!")
        conn.close()
        return
    
    # Get playerhistory for matching
    print("📂 Loading player history...")
    query_history = """
        SELECT DISTINCT playername, playerid, teamid, season
        FROM playerhistory
        WHERE season >= 2021  
    """
    df_history = pd.read_sql(query_history, conn)
    print(f"   Loaded {len(df_history):,} player-team-season records")
    
    # Track matches
    matches = []
    match_strategies = {
        'exact': 0,
        'name_mapping': 0,
        'normalized': 0,
        'fuzzy_same_team': 0,
        'cross_team_exact': 0,
        'cross_team_fuzzy': 0,
        'no_match': 0
    }
    
    print(f"\n🔍 Matching {total_unmatched:,} players...")
    print("-" * 80)
    
    for idx, row in df_unmatched.iterrows():
        prop_id = row['id']
        prop_player = row['player']
        prop_team = row['teamid']
        prop_season = row['season']
        
        # Filter history to same team and season
        candidates = df_history[
            (df_history['teamid'] == prop_team) & 
            (df_history['season'] == prop_season)
        ]
        
        # Also get candidates from other teams (for trades/wrong team data)
        candidates_other_teams = df_history[
            (df_history['teamid'] != prop_team) & 
            (df_history['season'] == prop_season)
        ]
        
        matched_playerid = None
        strategy = None
        score = 0
        
        if idx < 5:  # Only show first 5 for debugging
            print(f"\nDebug player {idx+1}: {prop_player}")
            print(f"  Prop team: {prop_team}, season: {prop_season}")
            print(f"  Same-team candidates: {len(candidates)}")
            print(f"  Other-team candidates: {len(candidates_other_teams)}")
            if len(candidates) > 0:
                print(f"  Sample candidates: {candidates['playername'].head(3).tolist()}")
            if len(candidates) == 0 and len(candidates_other_teams) > 0:
                print(f"  Sample other-team: {candidates_other_teams['playername'].head(3).tolist()}")

        # ===== SAME TEAM STRATEGIES (Priority 1-4) =====
        
        # Strategy 1: Exact match (case-insensitive)
        if len(candidates) > 0:
            exact_match = candidates[
                candidates['playername'].str.lower() == prop_player.lower()
            ]
            if len(exact_match) > 0:
                matched_playerid = exact_match.iloc[0]['playerid']
                strategy = 'exact'
                score = 100
        
        # Strategy 2: Check manual name mappings
        if not matched_playerid and prop_player in NAME_MAPPINGS:
            mapped_name = NAME_MAPPINGS[prop_player]
            if len(candidates) > 0:
                mapped_match = candidates[
                    candidates['playername'].str.lower() == mapped_name.lower()
                ]
                if len(mapped_match) > 0:
                    matched_playerid = mapped_match.iloc[0]['playerid']
                    strategy = 'name_mapping'
                    score = 100
            
            # If not found in same team, try other teams
            if not matched_playerid and len(candidates_other_teams) > 0:
                mapped_match = candidates_other_teams[
                    candidates_other_teams['playername'].str.lower() == mapped_name.lower()
                ]
                if len(mapped_match) > 0:
                    matched_playerid = mapped_match.iloc[0]['playerid']
                    strategy = 'name_mapping'
                    score = 100
        
        # Strategy 3: Normalized exact match (remove periods, suffixes, apostrophes, hyphens)
        if not matched_playerid and len(candidates) > 0:
            norm_prop = normalize_name(prop_player)
            for _, hist_row in candidates.iterrows():
                norm_hist = normalize_name(hist_row['playername'])
                if norm_prop == norm_hist:
                    matched_playerid = hist_row['playerid']
                    strategy = 'normalized'
                    score = 100
                    break
        
        # Strategy 4: Fuzzy matching (same team)
        if not matched_playerid and len(candidates) > 0:
            history_names = candidates['playername'].tolist()
            matched_name, score = fuzzy_match_name(prop_player, history_names, threshold=85)
            if matched_name:
                matched_row = candidates[candidates['playername'] == matched_name]
                if len(matched_row) > 0:
                    matched_playerid = matched_row.iloc[0]['playerid']
                    strategy = 'fuzzy_same_team'
        
        # ===== CROSS-TEAM STRATEGIES (Priority 5-6, for trades/errors) =====
        
        # Strategy 5: Cross-team normalized exact match
        if not matched_playerid and len(candidates_other_teams) > 0:
            norm_prop = normalize_name(prop_player)
            for _, hist_row in candidates_other_teams.iterrows():
                norm_hist = normalize_name(hist_row['playername'])
                if norm_prop == norm_hist:
                    matched_playerid = hist_row['playerid']
                    strategy = 'cross_team_exact'
                    score = 95
                    break
        
        # Strategy 6: Cross-team fuzzy match (high threshold to avoid wrong player)
        if not matched_playerid and len(candidates_other_teams) > 0:
            history_names = candidates_other_teams['playername'].tolist()
            matched_name, score = fuzzy_match_name(prop_player, history_names, threshold=92)
            if matched_name:
                matched_row = candidates_other_teams[candidates_other_teams['playername'] == matched_name]
                if len(matched_row) > 0:
                    matched_playerid = matched_row.iloc[0]['playerid']
                    strategy = 'cross_team_fuzzy'
        
        # Record match
        if matched_playerid:
            matches.append({
                'prop_id': prop_id,
                'playerid': matched_playerid,
                'strategy': strategy,
                'score': score
            })
            match_strategies[strategy] += 1
            
            # Show progress every 50 matches
            if len(matches) % 50 == 0:
                pct = len(matches) / total_unmatched * 100
                print(f"   Progress: {len(matches):,} / {total_unmatched:,} ({pct:.1f}%)")
        else:
            match_strategies['no_match'] += 1
    
    print(f"\n✅ Matching complete: {len(matches):,} / {total_unmatched:,} matched ({len(matches)/total_unmatched*100:.2f}%)")
    
    # Show strategy breakdown
    print(f"\n📊 Match Strategy Breakdown:")
    print(f"   Exact matches (same team):        {match_strategies['exact']:,}")
    print(f"   Name mappings:                     {match_strategies['name_mapping']:,}")
    print(f"   Normalized matches:                {match_strategies['normalized']:,}")
    print(f"   Fuzzy matches (same team):         {match_strategies['fuzzy_same_team']:,}")
    print(f"   Cross-team exact matches:          {match_strategies['cross_team_exact']:,}")
    print(f"   Cross-team fuzzy matches:          {match_strategies['cross_team_fuzzy']:,}")
    print(f"   No match found:                    {match_strategies['no_match']:,}")
    
    if len(matches) == 0:
        print("\n⚠️  No new matches found")
        conn.close()
        return
    
    # Update database
    print(f"\n💾 Updating database with {len(matches):,} matches...")
    
    update_count = 0
    for match in matches:
        cursor.execute(
            "UPDATE playerpropline SET playerid = %s WHERE id = %s",
            (match['playerid'], match['prop_id'])
        )
        update_count += 1
        if update_count % 100 == 0:
            conn.commit()  # Commit in batches
            print(f"   Committed {update_count:,} updates...")
    
    conn.commit()  # Final commit
    print(f"✅ Updated {len(matches):,} records")
    
    # Show final stats
    cursor.execute("""
        SELECT 
            COUNT(*) as total,
            COUNT(playerid) as matched,
            COUNT(*) - COUNT(playerid) as unmatched,
            ROUND(100.0 * COUNT(playerid) / COUNT(*), 2) as match_pct
        FROM playerpropline
    """)
    result = cursor.fetchone()
    
    print(f"\n📊 Final Statistics:")
    print(f"   Total props:     {result[0]:,}")
    print(f"   Matched:         {result[1]:,}")
    print(f"   Unmatched:       {result[2]:,}")
    print(f"   Match rate:      {result[3]}%")
    
    # Show remaining unmatched by betting event
    cursor.execute("""
        SELECT 
            betting_event,
            COUNT(*) - COUNT(playerid) as unmatched
        FROM playerpropline
        GROUP BY betting_event
        HAVING COUNT(*) - COUNT(playerid) > 0
        ORDER BY unmatched DESC
        LIMIT 10
    """)
    
    print(f"\n📊 Remaining Unmatched by Betting Event:")
    unmatched_events = cursor.fetchall()
    if unmatched_events:
        for row in unmatched_events:
            print(f"   {row[0]}: {row[1]:,}")
    else:
        print("   🎉 All betting events fully matched!")
    
    # Export unmatched for review
    cursor.execute("""
        SELECT DISTINCT player, teamid, pos, COUNT(*) as prop_count
        FROM playerpropline
        WHERE playerid IS NULL
        GROUP BY player, teamid, pos
        ORDER BY prop_count DESC
        LIMIT 30
    """)
    
    unmatched_players = cursor.fetchall()
    if unmatched_players:
        print(f"\n📝 Top 30 Unmatched Players (add to NAME_MAPPINGS if needed):")
        for i, row in enumerate(unmatched_players, 1):
            print(f"   {i:2d}. {row[0]:30s} ({row[1]}, {row[2]}): {row[3]:3d} props")
    else:
        print("\n🎉 No unmatched players remaining!")
    
    conn.close()
    
    print("\n" + "=" * 80)
    print("✅ MATCHING COMPLETE!")
    print("=" * 80)
    print("\nIf there are still unmatched players:")
    print("1. Add them to NAME_MAPPINGS in the script")
    print("2. Run the script again")
    print("3. Repeat until match rate is 100% (or close enough!)")

# ============================================================================
# MAIN EXECUTION
# ============================================================================

if __name__ == "__main__":
    try:
        match_playerids()
    except Exception as e:
        print(f"\n❌ ERROR: {e}")
        import traceback
        traceback.print_exc()