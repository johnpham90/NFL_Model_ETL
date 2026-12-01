"""
2025 NFL Props Dataset Analyzer
=================================

This module analyzes NFL player props CSV files to identify missing games
and data quality issues based on the actual NFL schedule.

Features:
    - Auto-detect current NFL week via API
    - Compare CSV data against expected games per week
    - Account for bye weeks in expected game counts
    - Identify weeks with missing or incomplete data
    - Generate summary statistics

Expected Games by Week (2025):
    - Weeks 1-4: 16 games (no byes)
    - Weeks 5-14: 14 games (bye weeks active)
    - Weeks 15-18: Variable (end of season)

Usage:
    # Analyze default file
    python playerproptest.py
    
    # Analyze specific file
    python playerproptest.py my_props_data.csv

Output:
    - Total records loaded
    - Games per week comparison
    - Missing game identification
    - Data completeness metrics

"""

import pandas as pd
import numpy as np
import sys
import os
import requests
from typing import Optional

# ============================================================================
# GET CURRENT NFL WEEK
# ============================================================================

def get_nfl_current_week(api_key: str = os.environ.get("SPORTSDATA_API_KEY")) -> Optional[int]:
    """
    Gets the current NFL week number
    
    Args:
        api_key: Your SportsData.io API key
        
    Returns:
        Integer representing current week number, or None if request fails
    """
    try:
        url = f"https://api.sportsdata.io/v3/nfl/scores/json/CurrentWeek?key={api_key}"
        response = requests.get(url)
        response.raise_for_status()
        
        return response.json()
    
    except requests.exceptions.RequestException as e:
        print(f"⚠️  Could not fetch current week: {e}")
        return None

# ============================================================================
# CONFIGURATION
# ============================================================================

if len(sys.argv) > 1:
    INPUT_FILE = sys.argv[1]
else:
    INPUT_FILE = 'nfl_props_2025_weeks_1_6.csv'  # DEFAULT

# 2025 NFL Schedule - Expected games per week based on bye weeks
EXPECTED_GAMES_2025 = {
    'Week 1': 16,  # Sept 4-9
    'Week 2': 16,  # Sept 11-16
    'Week 3': 16,  # Sept 18-23
    'Week 4': 16,  # Sept 25-30
    'Week 5': 14,  # Oct 2-7 (Byes: ARI, DET, JAX, LAR, LV, SEA)
    'Week 6': 14,  # Oct 9-14 (Byes: CLE, NYJ, PHI, TB)
    'Week 7': 14,  # Oct 16-21 (Byes: ATL, CHI, GB, PIT)
    'Week 8': 14,  # Oct 23-28 (Byes: BAL, HOU, IND, TEN)
    'Week 9': 14,  # Oct 30-Nov 4 (Byes: BUF, CAR, MIN, NE, NYG, SF)
    'Week 10': 14, # Nov 6-11 (Byes: CIN, DAL, KC, TB - note: some international)
    'Week 11': 14, # Nov 13-18 (Byes: DEN, LAC, MIA, WAS)
    'Week 12': 13, # Nov 20-25 (Byes: CAR, NE, NYG, SF + Thanksgiving)
    'Week 13': 14, # Nov 27-Dec 2 (Byes: ARI, DET, JAX, LAR)
    'Week 14': 14, # Dec 4-9 (Byes: CLE, GB, LV, SEA)
    'Week 15': 14, # Dec 11-16 (Byes: ATL, IND, NO, NYJ + Christmas games)
    'Week 16': 16, # Dec 18-23 (Christmas week - Saturday games)
    'Week 17': 16, # Dec 25-29 (Saturday games)
    'Week 18': 16, # Jan 4-5, 2026 (All games same time slots)
}

# ============================================================================
# LOAD DATA
# ============================================================================

print("="*80)
print(f"2025 NFL PROPS ANALYSIS: {INPUT_FILE}")
print("="*80)

# Get current week
print("\n🔍 Detecting current NFL week...")
current_week = get_nfl_current_week()

if current_week:
    print(f"✅ Current Week: {current_week}")
    print(f"📊 Will analyze Weeks 1-{current_week}")
else:
    print("⚠️  Using all weeks in dataset (couldn't detect current week)")
    current_week = 18  # Default to full season if API fails

try:
    df = pd.read_csv(INPUT_FILE)
except FileNotFoundError:
    print(f"\n❌ ERROR: File '{INPUT_FILE}' not found!")
    print("Usage: python analyzer_2025.py <filename.csv>")
    sys.exit(1)
except Exception as e:
    print(f"\n❌ ERROR: Could not read CSV: {e}")
    sys.exit(1)

print(f"\n📊 Dataset loaded: {len(df):,} total records")
print(f"📋 Columns: {', '.join(df.columns.tolist())}")

# Detect player column
player_col = None
for col in ['player', 'player_name', 'description', 'name']:
    if col in df.columns:
        player_col = col
        break

if player_col is None:
    print("\n❌ ERROR: Cannot find player column!")
    sys.exit(1)

print(f"✅ Using player column: '{player_col}'")

# ============================================================================
# BASIC STATISTICS
# ============================================================================

print("\n" + "="*80)
print("BASIC STATISTICS")
print("="*80)

total_games = df['event_id'].nunique()
total_players = df[player_col].nunique()
total_teams = pd.concat([df['home_team'], df['away_team']]).nunique()

print(f"\nTotal games: {total_games}")
print(f"Total unique players: {total_players:,}")
print(f"Total teams: {total_teams}")
print(f"Total prop lines: {len(df):,}")
print(f"Average props per game: {len(df) / total_games:.1f}")

# ============================================================================
# MARKET BREAKDOWN
# ============================================================================

print("\n" + "="*80)
print("MARKET BREAKDOWN")
print("="*80)

market_counts = df['betting_event'].value_counts()
print(f"\nProps by market type:")
print("-" * 80)
for market, count in market_counts.items():
    pct = (count / len(df)) * 100
    print(f"  {market:35s}: {count:5,} ({pct:5.1f}%)")

# ============================================================================
# WEEK-BY-WEEK ANALYSIS WITH MISSING GAMES
# ============================================================================

print("\n" + "="*80)
print(f"WEEK-BY-WEEK ANALYSIS (2025 Season - Up to Week {current_week})")
print("="*80)

week_stats = df.groupby('week').agg({
    'event_id': 'nunique',
    player_col: 'count'
}).rename(columns={
    'event_id': 'games',
    player_col: 'props'
})

print(f"\n{'Week':<15} {'Found':<8} {'Expected':<10} {'Missing':<10} {'Props':<10} {'Avg/Game':<10}")
print("-" * 80)

total_found = 0
total_expected = 0
total_props = 0
weeks_with_issues = []

# Check each week up to current week
for week_num in range(1, current_week + 1):
    week = f'Week {week_num}'
    expected = EXPECTED_GAMES_2025.get(week, 0)
    
    if week in week_stats.index:
        games = week_stats.loc[week, 'games']
        props = week_stats.loc[week, 'props']
        avg_props = props / games if games > 0 else 0
        missing = expected - games
        
        if missing == 0:
            status = "✅"
        elif missing > 0:
            status = "⚠️ "
            weeks_with_issues.append((week, games, expected, missing))
        else:
            status = "🎁"  # More than expected
        
        print(f"{status} {week:<13} {games:<8} {expected:<10} {missing:<10} {props:<10,} {avg_props:<10.1f}")
        
        total_found += games
        total_expected += expected
        total_props += props
    else:
        # Week completely missing
        weeks_with_issues.append((week, 0, expected, expected))
        print(f"❌ {week:<13} {0:<8} {expected:<10} {expected:<10} {0:<10} {0:<10}")
        total_expected += expected

print("-" * 80)
print(f"{'TOTAL':<15} {total_found:<8} {total_expected:<10} {total_expected - total_found:<10} {total_props:<10,} {total_props/total_found if total_found > 0 else 0:<10.1f}")

if total_found == total_expected:
    print(f"\n🎉 ALL EXPECTED GAMES FOUND! Perfect dataset through Week {current_week}!")
elif total_found > total_expected:
    print(f"\n✅ Found {total_found - total_expected} more games than expected")
else:
    print(f"\n⚠️  MISSING {total_expected - total_found} games across {len(weeks_with_issues)} weeks")

# ============================================================================
# DETAILED MISSING GAMES REPORT
# ============================================================================

if len(weeks_with_issues) > 0:
    print("\n" + "="*80)
    print("MISSING GAMES DETAILS")
    print("="*80)
    
    print(f"\n{len(weeks_with_issues)} week(s) with missing or incomplete data:")
    print("-" * 80)
    
    for week, found, expected, missing in weeks_with_issues:
        print(f"\n{week}:")
        print(f"  Found: {found} games")
        print(f"  Expected: {expected} games")
        print(f"  Missing: {missing} games")
        print(f"  Cost to re-scrape: {missing * 60} credits")
        
        # Show which games exist for this week
        if found > 0:
            week_games = df[df['week'] == week].groupby(['away_team', 'home_team']).size().reset_index(name='props')
            print(f"\n  Games found in {week}:")
            for idx, row in week_games.iterrows():
                print(f"    ✓ {row['away_team']} @ {row['home_team']} ({row['props']} props)")
            
            if missing > 0:
                print(f"\n  ⚠️  {missing} game(s) missing from this week")
                print(f"     Run the scraper for {week} to get missing games")

    total_missing_cost = sum(m[3] for m in weeks_with_issues) * 60
    print(f"\n💰 Total cost to fill gaps: {total_missing_cost:,} credits")
    
    # Provide actionable next steps
    print(f"\n📋 ACTION ITEMS:")
    print(f"-" * 80)
    for week, found, expected, missing in weeks_with_issues:
        if missing > 0:
            week_num = week.split()[1]
            print(f"  • Re-scrape {week} to get {missing} missing game(s)")
            print(f"    Command: Update WEEK_SCHEDULE to include only {week}")
            print(f"    Cost: {missing * 60} credits")
            print()

# ============================================================================
# GAMES WITH LOW PROP COUNTS
# ============================================================================

print("\n" + "="*80)
print("GAMES WITH LOW PROP COUNTS (<20)")
print("="*80)

props_per_game = df.groupby(['week', 'event_id', 'away_team', 'home_team']).size().reset_index(name='props')
low_prop_games = props_per_game[props_per_game['props'] < 20].sort_values('props')

if len(low_prop_games) > 0:
    print(f"\nFound {len(low_prop_games)} games with <20 props:")
    print("-" * 80)
    for idx, row in low_prop_games.iterrows():
        print(f"{row['week']:15s} {row['away_team']:25s} @ {row['home_team']:25s}: {row['props']:3d} props")
    
    print(f"\n💡 These games may need re-scraping with additional markets")
else:
    print("\n✅ All games have 20+ props! Excellent coverage!")

# ============================================================================
# TOP 20 PLAYERS
# ============================================================================

print("\n" + "="*80)
print("TOP 20 PLAYERS BY PROP COUNT")
print("="*80)

player_counts = df[player_col].value_counts().head(20)
print(f"\nPlayers with most prop lines:")
print("-" * 80)
for idx, (player, count) in enumerate(player_counts.items(), 1):
    print(f"{idx:2d}. {player:30s}: {count:4,} props")

# ============================================================================
# DATA QUALITY
# ============================================================================

print("\n" + "="*80)
print("DATA QUALITY CHECKS")
print("="*80)

# Check for duplicates
duplicates = df.duplicated(subset=['event_id', player_col, 'betting_event']).sum()
if duplicates > 0:
    print(f"\n⚠️  Found {duplicates:,} duplicate props")
else:
    print(f"\n✅ No duplicate props found")

# Check for missing odds
over_col = 'over_price' if 'over_price' in df.columns else 'over_odds' if 'over_odds' in df.columns else None
under_col = 'under_price' if 'under_price' in df.columns else 'under_odds' if 'under_odds' in df.columns else None

if over_col and under_col:
    no_odds = df[(df[over_col].isna()) & (df[under_col].isna())].shape[0]
    pct = (no_odds / len(df)) * 100
    if pct > 1:
        print(f"⚠️  {no_odds:,} props missing odds ({pct:.1f}%)")
    else:
        print(f"✅ {100-pct:.1f}% of props have odds")

# ============================================================================
# SUMMARY
# ============================================================================

print("\n" + "="*80)
print("2025 SEASON SUMMARY")
print("="*80)

completeness = (total_found / total_expected * 100) if total_expected > 0 else 0
quality = "Excellent" if duplicates == 0 and completeness >= 95 else "Good" if completeness >= 85 else "Needs Work"

print(f"""
📊 Games Found: {total_found} / {total_expected} ({completeness:.1f}%)
📈 Total Props: {len(df):,}
👥 Unique Players: {total_players:,}
🎯 Markets: {df['betting_event'].nunique()}
⚖️  Avg Props/Game: {len(df)/total_games:.1f}
✨ Data Quality: {quality}
""")

if completeness == 100 and duplicates == 0 and len(low_prop_games) < 5:
    print("🏆 OUTSTANDING! Complete and high-quality 2025 dataset!")
elif completeness >= 90:
    print("✅ Very good coverage - minor gaps can be filled if needed")
elif completeness >= 75:
    print("⚠️  Decent coverage but significant gaps remain")
else:
    print("❌ Substantial data missing - recommend re-scraping")

print("\n" + "="*80)