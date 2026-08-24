"""
NFL Player Props CSV Database Loader
======================================

This module loads historical player prop betting data from CSV files into
the PostgreSQL database. It handles data transformation, team code
normalization, and game summary ID generation.

Field Mapping:
    CSV Column      -> Database Column
    Week            -> week (parsed: "20W01" -> 1)
    Hteam           -> hometeamid
    Ateam           -> awayteamid
    Player          -> player
    Betting Event   -> betting_event
    Team            -> teamid
    POS             -> pos
    PropLine        -> prop_line
    O-Odds          -> over_odds
    U-Odds          -> under_odds
    O-Result        -> stats_results
    O-Margin        -> margin
    O-W/L/P         -> results

Team Code Normalization:
    - TB -> TAM (Tampa Bay)
    - GB -> GNB (Green Bay)
    - KC -> KAN (Kansas City)
    - NE -> NWE (New England)
    - NO -> NOR (New Orleans)
    - SF -> SFO (San Francisco)
    - LVS -> LVR (Las Vegas)
    - JAC -> JAX (Jacksonville)

Usage:
    # Load 2022 season props
    df = load_csv(CSV_FILE)
    df = transform_data(df, SEASON)
    insert_to_database(df)

Database Table:
    stats.playerpropline - Player prop lines with betting data
"""

import pandas as pd
import psycopg2
from pathlib import Path
import re
from Utilities.db_utilis import DB_PARAMS

# ============================================================================
# CONFIGURATION
# ============================================================================

CSV_FILE = r'C:\NFL Betting Model\NFL-2022-Player-Prop-Results-1.csv'
SEASON = 2022  # Set this to the season you're importing

# ============================================================================
# FIELD MAPPING - YOUR SPECIFIED FIELDS + WEEK + SEASON
# ============================================================================

FIELD_MAPPING = {
    # CSV Column Name : Database Column Name
    'Week'           : 'week',           # Will be parsed: 20W01 → 1
    'Hteam'          : 'hometeamid',
    'Ateam'          : 'awayteamid',
    'Player'         : 'player',
    'Betting Event'  : 'betting_event',
    'Team'           : 'teamid',
    'POS'            : 'pos',
    'PropLine'       : 'prop_line',
    'O-Odds'         : 'over_odds',
    'U-Odds'         : 'under_odds',   
    'O-Result'       : 'stats_results',
    'O-Margin'       : 'margin',
    'O-W/L/P'        : 'results'
}
# Note: season will be added automatically from SEASON constant

# ============================================================================
# DATABASE SCHEMA
# ============================================================================

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS stats.playerpropline (
    id SERIAL PRIMARY KEY,
    gamesummaryid TEXT,
    season INTEGER,
    week INTEGER,
    hometeamid TEXT,
    awayteamid TEXT,
    player TEXT,
    betting_event TEXT,
    teamid TEXT,
    pos TEXT,
    prop_line DOUBLE PRECISION,
    over_odds INTEGER,
    under_odds INTEGER,
    stats_results DOUBLE PRECISION,
    margin DOUBLE PRECISION,
    results TEXT
);
"""
# ============================================================================
# TEAM NAME NORMALIZATION (2-letter → 3-letter codes)
# ============================================================================

TEAM_NORMALIZATION = {
    'TB': 'TAM',   # Tampa Bay Buccaneers
    'GB': 'GNB',   # Green Bay Packers
    'KC': 'KAN',   # Kansas City Chiefs
    'NE': 'NWE',   # New England Patriots
    'NO': 'NOR',   # New Orleans Saints
    'SF': 'SFO',   # San Francisco 49ers
    'LVS': 'LVR',  # Las Vegas Raiders
    'JAC': 'JAX'
}

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

def parse_week(week_str):
    """Parse week from format '20W01' to integer 1"""
    if pd.isna(week_str):
        return None
    import re
    match = re.search(r'W(\d+)', str(week_str))
    return int(match.group(1)) if match else None

def clean_text(text):
    """Clean text by trimming whitespace"""
    if pd.isna(text):
        return None
    return str(text).strip()

def normalize_team(team_code):
    """Convert 2-letter codes to 3-letter codes"""
    if pd.isna(team_code):
        return None
    
    team_code = str(team_code).strip().upper()
    
    # Apply normalization mapping, return original if not in map
    return TEAM_NORMALIZATION.get(team_code, team_code)

def create_gamesummaryid(season, week, awayteamid, hometeamid):
    """Create game summary ID: gs202101KCGB"""
    if pd.isna(season) or pd.isna(week) or pd.isna(awayteamid) or pd.isna(hometeamid):
        return None
    
    # Format week with leading zero if needed (1 → 01, 15 → 15)
    week_str = str(int(week)).zfill(2)
    
    return f"gs-{int(season)}{week_str}{awayteamid}{hometeamid}"

# ============================================================================
# MAIN FUNCTIONS
# ============================================================================

def load_csv(csv_file):
    """Load CSV file"""
    print(f"📂 Loading CSV: {csv_file}")
    
    if not Path(csv_file).exists():
        raise FileNotFoundError(f"❌ CSV file not found: {csv_file}")
    
    df = pd.read_csv(csv_file)
    print(f"✅ Loaded {len(df):,} rows, {len(df.columns)} columns")
    
    return df

def transform_data(df, season):
    """Transform CSV data - extract only the specified fields"""
    print(f"\n🔄 Extracting specified fields for {season} season...")
    
    # Create new dataframe with only mapped columns
    df_clean = pd.DataFrame()
    
    missing_cols = []
    for csv_col, db_col in FIELD_MAPPING.items():
        if csv_col in df.columns:
            df_clean[db_col] = df[csv_col]
        else:
            print(f"   ⚠️  Warning: Column '{csv_col}' not found in CSV")
            missing_cols.append(csv_col)
            df_clean[db_col] = None
    
    if missing_cols:
        print(f"\n   ⚠️  Missing columns: {', '.join(missing_cols)}")
    
    # Add season column
    df_clean['season'] = season
    print(f"   ✅ Added season: {season}")
    
    # Parse week: "20W01" → 1, "21W15" → 15
    if 'week' in df_clean.columns:
        print("   🔄 Parsing week numbers...")
        df_clean['week'] = df_clean['week'].apply(parse_week)
        week_min = df_clean['week'].min()
        week_max = df_clean['week'].max()
        print(f"   ✅ Week range: {week_min} to {week_max}")
    
    # Clean text fields
    text_columns = ['player', 'betting_event', 'pos', 'results']
    for col in text_columns:
        if col in df_clean.columns:
            df_clean[col] = df_clean[col].apply(clean_text)
    
    # Normalize team codes (do this before creating gamesummaryid)
    team_columns = ['hometeamid', 'awayteamid', 'teamid']
    for col in team_columns:
        if col in df_clean.columns:
            df_clean[col] = df_clean[col].apply(normalize_team)
    
    # Create gamesummaryid field
    if all(col in df_clean.columns for col in ['season', 'week', 'awayteamid', 'hometeamid']):
        print("   🔄 Creating gamesummaryid field...")
        df_clean['gamesummaryid'] = df_clean.apply(
            lambda row: create_gamesummaryid(
                row['season'], 
                row['week'], 
                row['awayteamid'], 
                row['hometeamid']
            ), 
            axis=1
        )
        print(f"   ✅ Created gamesummaryid (example: {df_clean['gamesummaryid'].iloc[0]})")
    
    # Convert numeric columns
    numeric_columns = {
    'season': 'Int64',
    'week': 'Int64',
    'prop_line': 'float64',
    'over_odds': 'Int64',         # ← NEW
    'under_odds': 'Int64',        # ← NEW
    'stats_results': 'float64',
    'margin': 'float64'
}
    
    for col, dtype in numeric_columns.items():
        if col in df_clean.columns:
            df_clean[col] = pd.to_numeric(df_clean[col], errors='coerce')
            if dtype == 'Int64':
                df_clean[col] = df_clean[col].astype(dtype)
    
    # Remove rows with critical missing data
    before_count = len(df_clean)
    df_clean = df_clean.dropna(subset=['player', 'prop_line', 'stats_results'])
    after_count = len(df_clean)
    
    removed = before_count - after_count
    if removed > 0:
        print(f"   ℹ️  Removed {removed:,} rows with missing critical data")
    
    print(f"✅ Transformation complete: {len(df_clean):,} valid rows")
    
    # Show summary
    print(f"\n   📊 Data Summary:")
    print(f"   Season: {season}")
    print(f"   Unique players: {df_clean['player'].nunique():,}")
    print(f"   Unique games: {df_clean['gamesummaryid'].nunique():,}")
    print(f"   Unique prop types: {df_clean['betting_event'].nunique()}")
    print(f"   Unique teams: {df_clean['teamid'].nunique()}")
    
    # Show team normalization examples
    if 'teamid' in df_clean.columns:
        unique_teams = sorted(df_clean['teamid'].dropna().unique())
        print(f"   Teams found: {', '.join(unique_teams)}")
    
    return df_clean

def create_database():
    """Create database table in stats schema"""
    print(f"\n🗄️  Connecting to PostgreSQL database...")
    
    try:
        conn = psycopg2.connect(**DB_PARAMS)
        conn.autocommit = False
        cursor = conn.cursor()
        
        # Create stats schema if it doesn't exist
        cursor.execute("CREATE SCHEMA IF NOT EXISTS stats;")
        
        # Set search path
        cursor.execute("SET search_path TO stats;")
        
        # Create table
        cursor.execute(SCHEMA_SQL)
        
        conn.commit()
        print("✅ Database schema created/verified")
        return conn
        
    except Exception as e:
        print(f"❌ Error creating database: {e}")
        if 'conn' in locals():
            conn.rollback()
        raise

def load_to_database(df, conn, season):
    """Load dataframe to PostgreSQL database"""
    print(f"\n💾 Loading {season} season data to database...")
    
    try:
        cursor = conn.cursor()
        
        # Set search path
        cursor.execute("SET search_path TO stats;")
        
        # Drop id column if it exists (will be auto-generated by SERIAL)
        if 'id' in df.columns:
            df = df.drop('id', axis=1)
        
        # Convert DataFrame to list of tuples for insertion
        columns = list(df.columns)
        values = [tuple(x) for x in df.to_numpy()]
        
        # Create INSERT statement
        columns_str = ', '.join([f'"{col}"' for col in columns])
        placeholders = ', '.join(['%s'] * len(columns))
        insert_sql = f'INSERT INTO playerpropline ({columns_str}) VALUES ({placeholders})'
        
        # Execute batch insert
        cursor.executemany(insert_sql, values)
        
        conn.commit()
        print(f"✅ Loaded {len(df):,} rows to playerpropline table")
        
    except Exception as e:
        print(f"❌ Error loading data: {e}")
        conn.rollback()
        raise

def validate_database(conn):
    """Validate loaded data"""
    print("\n🔍 Validating database...")
    
    cursor = conn.cursor()
    
    # Set search path
    cursor.execute("SET search_path TO stats;")
    
    # Total row count
    cursor.execute("SELECT COUNT(*) FROM playerpropline")
    total = cursor.fetchone()[0]
    print(f"   Total rows: {total:,}")
    
    # Check by season
    cursor.execute("""
        SELECT season, COUNT(*) as count
        FROM playerpropline
        GROUP BY season
        ORDER BY season
    """)
    print(f"\n   Rows by season:")
    for row in cursor.fetchall():
        print(f"   {row[0]}: {row[1]:,} props")
    
    # Check data completeness
    cursor.execute("""
        SELECT 
            COUNT(player) as has_player,
            COUNT(prop_line) as has_line,
            COUNT(stats_results) as has_results,
            COUNT(results) as has_result_label
        FROM playerpropline
    """)
    result = cursor.fetchone()
    print(f"\n   Data completeness:")
    print(f"   Has player: {result[0]:,} ({result[0]/total*100:.1f}%)")
    print(f"   Has prop_line: {result[1]:,} ({result[1]/total*100:.1f}%)")
    print(f"   Has stats_results: {result[2]:,} ({result[2]/total*100:.1f}%)")
    print(f"   Has results: {result[3]:,} ({result[3]/total*100:.1f}%)")
    
    # Results distribution
    cursor.execute("""
        SELECT results, COUNT(*) as count
        FROM playerpropline
        WHERE results IS NOT NULL
        GROUP BY results
        ORDER BY count DESC
    """)
    print(f"\n   Results distribution:")
    results_data = cursor.fetchall()
    total_with_results = sum(row[1] for row in results_data)
    
    for row in results_data:
        count = row[1]
        pct = (count / total_with_results) * 100
        print(f"   {row[0]}: {count:,} ({pct:.1f}%)")
    
    # Top betting events
    cursor.execute("""
        SELECT betting_event, COUNT(*) as count
        FROM playerpropline
        GROUP BY betting_event
        ORDER BY count DESC
        LIMIT 10
    """)
    print(f"\n   Top 10 betting events:")
    for row in cursor.fetchall():
        print(f"   {row[0]}: {row[1]:,}")
    
    # Position distribution
    cursor.execute("""
        SELECT pos, COUNT(*) as count
        FROM playerpropline
        WHERE pos IS NOT NULL
        GROUP BY pos
        ORDER BY count DESC
    """)
    print(f"\n   Position distribution:")
    for row in cursor.fetchall():
        print(f"   {row[0]}: {row[1]:,}")
    
    print("\n✅ Validation complete!")

def show_sample_data(conn):
    """Show sample data from database"""
    print("\n📊 Sample Data (first 5 rows):")
    print("=" * 75)
    
    cursor = conn.cursor()
    cursor.execute("SET search_path TO stats;")
    cursor.execute("SELECT * FROM playerpropline LIMIT 5")
    
    columns = [desc[0] for desc in cursor.description]
    rows = cursor.fetchall()
    
    for idx, row in enumerate(rows, 1):
        row_dict = dict(zip(columns, row))
        print(f"\nRow {idx}:")
        print(f"  Game ID: {row_dict['gamesummaryid']}")
        print(f"  Season: {row_dict['season']}, Week: {row_dict['week']}")
        print(f"  Player: {row_dict['player']}")
        print(f"  Team: {row_dict['teamid']} ({row_dict['pos']})")
        print(f"  Event: {row_dict['betting_event']}")
        print(f"  Game: {row_dict['awayteamid']} @ {row_dict['hometeamid']}")
        print(f"  Line: {row_dict['prop_line']} (over: {row_dict['over_odds']}, under: {row_dict['under_odds']})")        
        print(f"  Actual: {row_dict['stats_results']}")
        print(f"  Margin: {row_dict['margin']:+.1f}")
        print(f"  Result: {row_dict['results']}")

# ============================================================================
# MAIN EXECUTION
# ============================================================================

def main():
    """Main execution function"""
    print("=" * 75)
    print("NFL PLAYER PROPS DATABASE LOADER")
    print("=" * 75)
    print(f"\nImporting Season: {SEASON}")
    print("\nLoading these 14 fields:")
    print("  1. gamesummaryid (generated: gs202101KCGB)")
    print("  2. season (from config)")
    print("  3. week (parsed: 20W01 → 1)")
    print("  4. hometeamid (normalized)")
    print("  5. awayteamid (normalized)")
    print("  6. player")
    print("  7. betting_event")
    print("  8. teamid (normalized)")
    print("  9. pos")
    print(" 10. prop_line")
    print(" 11. over_odds")
    print(" 12. under_odds")
    print(" 12. stats_results")
    print(" 13. margin")
    print(" 14. results")
    print("=" * 75)
    
    try:
        # Load CSV
        df = load_csv(CSV_FILE)
        
        # Transform data (extract only specified fields)
        df_clean = transform_data(df, SEASON)
        
        # Create database
        conn = create_database()
        
        # Load to database
        load_to_database(df_clean, conn, SEASON)
        
        # Validate
        validate_database(conn)
        
        # Show samples
        show_sample_data(conn)
        
        # Close connection
        conn.close()
        
        print("\n" + "=" * 75)
        print(f"✅ SUCCESS! {SEASON} season loaded to PostgreSQL")
        print("=" * 75)
        print("\nDatabase: Supabase PostgreSQL")
        print("Schema: stats")
        print("Table: playerpropline")
        print("\nNext steps:")
        print("1. Connect to database using provided credentials")
        print("2. Query data: SELECT * FROM stats.playerpropline WHERE season = 2021 LIMIT 10;")
        print("3. Import 2022 season by changing SEASON = 2022 and re-running")
        print("4. Start building your ML model!")
        print("\nQuick test query:")
        print(f"  SELECT season, week, player, betting_event, prop_line, stats_results, results")
        print("  FROM stats.playerpropline")
        print(f"  WHERE season = {SEASON} AND results = 'Win'")
        print("  LIMIT 10;")
        
    except FileNotFoundError as e:
        print(f"\n❌ ERROR: {e}")
        print("\nMake sure your CSV file is in the same directory as this script.")
        print(f"Looking for: {CSV_FILE}")
        
    except Exception as e:
        print(f"\n❌ ERROR: {e}")
        import traceback
        traceback.print_exc()
        raise

if __name__ == "__main__":
    main()