"""
NFL Player Props Scraper - Current Season
===========================================

This module scrapes current NFL player props from The Odds API and saves
them to organized weekly CSV files for later database loading.

Features:
    - Auto-detect current NFL week
    - Scrape only current week's games (not historical)
    - Save to organized folder structure
    - Handle all major player prop markets
    - Use DraftKings as primary bookmaker

Markets Scraped:
    - player_pass_tds: Passing Touchdowns
    - player_pass_yds: Passing Yards
    - player_rush_yds: Rushing Yards
    - player_reception_yds: Receiving Yards
    - player_receptions: Receptions
    - player_anytime_td: Anytime Touchdown Scorer

Output Structure:
    C:/NFLStats/data/2025/Week_{X}/2025_WeekX_Player_Prop_Lines.csv

Usage:
    # Run as main script to scrape current week
    python currentseason_playerpropsline.py

API:
    Uses The Odds API (api.the-odds-api.com)
    Requires valid API key for access.
"""

import os
import requests
import pandas as pd
from pathlib import Path
from typing import Optional
from datetime import datetime

# ============================================================================
# GET CURRENT NFL WEEK
# ============================================================================

def get_nfl_current_week(api_key: str = os.environ.get("SPORTSDATA_API_KEY")) -> Optional[int]:
    """Gets the current NFL week number"""
    try:
        url = f"https://api.sportsdata.io/v3/nfl/scores/json/CurrentWeek?key={api_key}"
        response = requests.get(url)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        print(f"Error fetching current week: {e}")
        return None

# ============================================================================
# CONFIGURATION
# ============================================================================

API_KEY = os.environ["ODDS_API_KEY"]
SPORT_KEY = 'americanfootball_nfl'
BOOKMAKER = 'draftkings'
SEASON = 2025
BASE_DIR = r"C:\NFLStats\data\2025"  # r prefix makes it a raw string

PLAYER_MARKETS = [
    'player_pass_tds',
    'player_pass_yds',
    'player_rush_yds',
    'player_reception_yds',
    'player_receptions',
    'player_anytime_td'
]

# Week date ranges for 2025 season
WEEK_DATES = {
    1: {'start': '2025-09-04', 'end': '2025-09-09'},
    2: {'start': '2025-09-11', 'end': '2025-09-16'},
    3: {'start': '2025-09-18', 'end': '2025-09-23'},
    4: {'start': '2025-09-25', 'end': '2025-09-30'},
    5: {'start': '2025-10-02', 'end': '2025-10-07'},
    6: {'start': '2025-10-09', 'end': '2025-10-14'},
    7: {'start': '2025-10-16', 'end': '2025-10-21'},
    8: {'start': '2025-10-23', 'end': '2025-10-28'},
    9: {'start': '2025-10-30', 'end': '2025-11-04'},
    10: {'start': '2025-11-06', 'end': '2025-11-11'},
    11: {'start': '2025-11-13', 'end': '2025-11-18'},
    12: {'start': '2025-11-20', 'end': '2025-11-25'},
    13: {'start': '2025-11-27', 'end': '2025-12-02'},
    14: {'start': '2025-12-04', 'end': '2025-12-09'},
    15: {'start': '2025-12-11', 'end': '2025-12-16'},
    16: {'start': '2025-12-18', 'end': '2025-12-23'},
    17: {'start': '2025-12-25', 'end': '2025-12-29'},
    18: {'start': '2026-01-04', 'end': '2026-01-05'},
}

# ============================================================================
# FILE MANAGEMENT
# ============================================================================

def get_week_filepath(week_num: int) -> str:
    """Generate filepath for a specific week"""
    week_dir = Path(BASE_DIR) / f"Week_{week_num}"
    week_dir.mkdir(parents=True, exist_ok=True)
    filename = f"{SEASON}_Week{week_num}_Player_Prop_Lines.csv"
    return str(week_dir / filename)

def determine_week_from_date(commence_time: str) -> Optional[int]:
    """Determine which week a game belongs to based on commence time"""
    try:
        game_date = datetime.fromisoformat(commence_time.replace('Z', '+00:00')).date()
        
        for week_num, dates in WEEK_DATES.items():
            start_date = datetime.strptime(dates['start'], '%Y-%m-%d').date()
            end_date = datetime.strptime(dates['end'], '%Y-%m-%d').date()
            
            if start_date <= game_date <= end_date:
                return week_num
        
        return None
    except:
        return None

# ============================================================================
# API FUNCTIONS
# ============================================================================

def get_events():
    """Fetch all current NFL events"""
    url = f'https://api.the-odds-api.com/v4/sports/{SPORT_KEY}/events'
    params = {'apiKey': API_KEY}
    response = requests.get(url, params=params)
    response.raise_for_status()
    return response.json()

def get_player_props(event_id):
    """Fetch player props for a specific event"""
    markets = ','.join(PLAYER_MARKETS)
    url = f'https://api.the-odds-api.com/v4/sports/{SPORT_KEY}/events/{event_id}/odds'
    params = {
        'apiKey': API_KEY,
        'regions': 'us',
        'markets': markets,
        'bookmakers': BOOKMAKER,
        'oddsFormat': 'american'
    }
    response = requests.get(url, params=params)
    response.raise_for_status()
    return response.json()

# ============================================================================
# MAIN EXECUTION
# ============================================================================

def main():
    print("="*80)
    print("NFL PLAYER PROPS SCRAPER - CURRENT WEEK ONLY")
    print("="*80)
    
    # Get current week
    print("\n🔍 Detecting current NFL week...")
    current_week = get_nfl_current_week()
    
    if not current_week:
        print("❌ Could not detect current week. Exiting.")
        return
    
    print(f"✅ Current Week: {current_week}")
    print(f"📊 Will scrape ONLY Week {current_week}")
    
    # Fetch events
    print("\n📡 Fetching NFL events...")
    events = get_events()
    print(f"✅ Found {len(events)} events")
    
    # Filter events to only current week
    current_week_events = []
    
    for event in events:
        commence_time = event.get('commence_time', '')
        week_num = determine_week_from_date(commence_time)
        
        if week_num == current_week:
            current_week_events.append(event)
    
    print(f"📌 Found {len(current_week_events)} games in Week {current_week}")
    
    if not current_week_events:
        print(f"⚠️  No games found for Week {current_week}")
        return
    
    # Process only current week games
    week_props = []
    
    for event in current_week_events:
        event_id = event['id']
        home_team = event['home_team']
        away_team = event['away_team']
        commence_time = event.get('commence_time', '')
        
        print(f"\n📊 Fetching props: {away_team} @ {home_team}")
        
        try:
            data = get_player_props(event_id)
        except requests.HTTPError as e:
            print(f"  ❌ Failed: {e}")
            continue
        
        if not data or 'bookmakers' not in data:
            print(f"  ⚠️  No data available")
            continue
        
        # Process bookmaker data
        for bookmaker in data.get('bookmakers', []):
            if bookmaker['key'] != BOOKMAKER:
                continue
            
            combined = {}
            
            for market_data in bookmaker.get('markets', []):
                if market_data['key'] not in PLAYER_MARKETS:
                    continue
                
                for outcome in market_data.get('outcomes', []):
                    key = (market_data['key'], outcome['description'], outcome.get('point'))
                    if key not in combined:
                        combined[key] = {
                            'week': f'Week {current_week}',
                            'event_id': event_id,
                            'home_team': home_team,
                            'away_team': away_team,
                            'commence_time': commence_time,
                            'bookmaker': BOOKMAKER,
                            'market': market_data['key'],
                            'player': outcome['description'],
                            'point': outcome.get('point'),
                            'over_price': None,
                            'under_price': None,
                            'last_update': market_data.get('last_update')
                        }
                    if outcome['name'].lower() == 'over':
                        combined[key]['over_price'] = outcome['price']
                    elif outcome['name'].lower() == 'under':
                        combined[key]['under_price'] = outcome['price']
            
            week_props.extend(combined.values())
        
        print(f"  ✅ Collected {len(combined)} props")
    
    # Save current week file
    print("\n" + "="*80)
    print(f"SAVING WEEK {current_week} FILE")
    print("="*80)
    
    if not week_props:
        print(f"\n⚠️  No props collected for Week {current_week}")
        return
    
    new_df = pd.DataFrame(week_props)
    filepath = get_week_filepath(current_week)
    
    # Check if file already exists
    if Path(filepath).exists():
        print(f"\n📂 Existing file found - will append and deduplicate")
        existing_df = pd.read_csv(filepath)
        print(f"   Existing props: {len(existing_df):,}")
        print(f"   New props: {len(new_df):,}")
        
        # Combine old and new
        combined_df = pd.concat([existing_df, new_df], ignore_index=True)
        print(f"   Combined: {len(combined_df):,}")
        
        # Remove duplicates based on event_id, player, market, and point
        before_dedup = len(combined_df)
        combined_df = combined_df.drop_duplicates(
            subset=['event_id', 'player', 'market', 'point'],
            keep='last'  # Keep the most recent data
        )
        after_dedup = len(combined_df)
        
        dupes_removed = before_dedup - after_dedup
        if dupes_removed > 0:
            print(f"   Removed {dupes_removed:,} duplicate props")
        
        df = combined_df
    else:
        print(f"\n📄 Creating new file")
        df = new_df
    
    # Save to CSV
    df.to_csv(filepath, index=False)
    
    print(f"\n✅ Week {current_week}:")
    print(f"   File: {filepath}")
    print(f"   Total props: {len(df):,}")
    print(f"   Games: {df['event_id'].nunique()}")
    
    # Market summary
    summary = df.groupby('market').size().sort_values(ascending=False)
    print(f"   Markets:")
    for market, count in summary.items():
        print(f"     - {market}: {count} props")
    
    # Final summary
    print("\n" + "="*80)
    print("SUCCESS!")
    print("="*80)
    print(f"Week {current_week} props saved to:")
    print(f"{filepath}")
    print(f"\nTotal props: {len(df):,}")
    print(f"Total games: {df['event_id'].nunique()}")

if __name__ == '__main__':
    main()