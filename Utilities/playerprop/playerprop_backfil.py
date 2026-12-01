"""
Player Props Backfill - Missing Week 5 Games
=============================================

This module scrapes missing Week 5 player prop data and appends it to the
existing CSV file. It handles games that were not captured in the original scrape.

Features:
    - Scrape specific missing games by event_id
    - Use multiple API keys for extended quota
    - Try multiple query dates to find available odds
    - Parse and format props consistently with existing data
    - Append new data to existing CSV without duplicates

Missing Games Handled:
    - Buffalo Bills vs New England Patriots (Week 5)
    - Jacksonville Jaguars vs Kansas City Chiefs (Week 5)

Markets Scraped:
    - player_pass_tds: Passing Touchdowns
    - player_pass_yds: Passing Yards
    - player_rush_yds: Rushing Yards
    - player_reception_yds: Receiving Yards
    - player_receptions: Receptions
    - player_anytime_td: Anytime Touchdown Scorer

Usage:
    # Run as main script
    python playerprop_backfil.py

API:
    Uses The Odds API historical endpoint for past games.
"""

import os
import requests
import pandas as pd
import time
from datetime import datetime, timedelta
from typing import List, Dict

# ============================================================================
# CONFIGURATION
# ============================================================================

API_KEYS = [k.strip() for k in os.environ.get("ODDS_API_KEYS", "").split(",") if k.strip()]

BASE_URL = "https://api.the-odds-api.com/v4"
SPORT = "americanfootball_nfl"
EXISTING_CSV = "nfl_props_2025_weeks_1_6.csv"  # UPDATE THIS
OUTPUT_CSV = "nfl_props_2025_weeks_1_6.csv"     # Same file to update

# Missing Week 5 games
MISSING_GAMES = [
    {
        'event_id': 'ba826e757d625a676452b8d3d6971bb0',
        'commence_time': '2025-10-06T00:21:00Z',
        'home_team': 'Buffalo Bills',
        'away_team': 'New England Patriots',
        'week': 'Week 5'
    },
    {
        'event_id': '1910db6879dddf37e4f86f0bcf1c9547',
        'commence_time': '2025-10-07T00:16:00Z',
        'home_team': 'Jacksonville Jaguars',
        'away_team': 'Kansas City Chiefs',
        'week': 'Week 5'
    }
]

MARKETS = [
    'player_pass_tds',
    'player_pass_yds',
    'player_rush_yds',
    'player_reception_yds',
    'player_receptions',
    'player_anytime_td'
]

MARKET_NAMES = {
    'player_rush_yds': 'Rushing Yards',
    'player_receptions': 'Receptions',
    'player_pass_tds': 'Passing Touchdowns',
    'player_pass_yds': 'Passing Yards',
    'player_reception_yds': 'Receiving Yards',
    'player_anytime_td': 'Anytime Touchdown Scorer'
}

# ============================================================================
# API KEY MANAGER
# ============================================================================

class APIKeyManager:
    def __init__(self, api_keys):
        self.api_keys = api_keys
        self.current_index = 0
    
    def get_current_key(self):
        return self.api_keys[self.current_index]
    
    def rotate_to_next_key(self):
        self.current_index += 1
        if self.current_index >= len(self.api_keys):
            return False
        print(f"\n🔄 Switched to API Key #{self.current_index + 1}")
        return True
    
    def check_quota(self):
        try:
            response = requests.get(
                f"{BASE_URL}/sports",
                params={'apiKey': self.get_current_key()}
            )
            return int(response.headers.get('x-requests-remaining', 0))
        except:
            return 0

# ============================================================================
# SCRAPING FUNCTIONS
# ============================================================================

def scrape_game_props(game, key_manager):
    """Scrape props for a single game."""
    event_id = game['event_id']
    commence_time = game['commence_time']
    
    try:
        base_date = datetime.fromisoformat(commence_time.replace('Z', '+00:00'))
    except:
        print(f"  ❌ Invalid date: {commence_time}")
        return []
    
    query_dates = [
        (base_date - timedelta(days=2)).strftime('%Y-%m-%dT12:00:00Z'),
        (base_date - timedelta(days=1)).strftime('%Y-%m-%dT12:00:00Z'),
        (base_date - timedelta(hours=6)).strftime('%Y-%m-%dT%H:00:00Z'),
    ]
    
    url = f"{BASE_URL}/historical/sports/{SPORT}/events/{event_id}/odds"
    
    for query_date in query_dates:
        # Check quota
        if key_manager.check_quota() < 60:
            if not key_manager.rotate_to_next_key():
                print(f"  ⚠️ Out of credits!")
                return []
        
        params = {
            'apiKey': key_manager.get_current_key(),
            'date': query_date,
            'bookmakers': 'draftkings',
            'markets': ','.join(MARKETS),
            'oddsFormat': 'american'
        }
        
        try:
            response = requests.get(url, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()
            
            if 'data' in data and data['data'].get('bookmakers'):
                return parse_props(data['data'], game['week'])
            
            time.sleep(0.5)
        except Exception as e:
            print(f"    Error: {e}")
            time.sleep(0.5)
    
    return []


def parse_props(game_data, week_label):
    """Parse API response into flat records."""
    records = []
    
    for bookmaker in game_data.get('bookmakers', []):
        if bookmaker['key'] != 'draftkings':
            continue
        
        for market in bookmaker.get('markets', []):
            market_key = market.get('key', '')
            betting_event = MARKET_NAMES.get(market_key, market_key)
            
            player_props = {}
            
            for outcome in market.get('outcomes', []):
                player_name = outcome.get('description', outcome.get('name', ''))
                
                if player_name not in player_props:
                    player_props[player_name] = {
                        'week': week_label,
                        'event_id': game_data.get('id', ''),
                        'sport_key': game_data.get('sport_key', ''),
                        'sport_title': game_data.get('sport_title', ''),
                        'home_team': game_data.get('home_team', ''),
                        'away_team': game_data.get('away_team', ''),
                        'commence_time': game_data.get('commence_time', ''),
                        'bookmaker_key': bookmaker.get('key', ''),
                        'bookmaker_title': bookmaker.get('title', ''),
                        'bookmaker_last_update': bookmaker.get('last_update', ''),
                        'market_key': market_key,
                        'market_last_update': market.get('last_update', ''),
                        'betting_event': betting_event,
                        'player': player_name,
                        'prop_line': outcome.get('point'),
                        'over_odds': None,
                        'under_odds': None,
                        'over_price': None,
                        'under_price': None
                    }
                
                outcome_name = outcome.get('name', '').lower()
                if outcome_name in ['over', 'yes']:
                    player_props[player_name]['over_odds'] = outcome.get('price')
                    player_props[player_name]['over_price'] = outcome.get('price')
                elif outcome_name == 'under':
                    player_props[player_name]['under_odds'] = outcome.get('price')
                    player_props[player_name]['under_price'] = outcome.get('price')
            
            records.extend(player_props.values())
    
    return records


# ============================================================================
# MAIN EXECUTION
# ============================================================================

def main():
    print("="*80)
    print("SCRAPE MISSING WEEK 5 GAMES AND APPEND TO CSV")
    print("="*80)
    
    # Initialize key manager
    key_manager = APIKeyManager(API_KEYS)
    
    print(f"\n💰 Starting quota: {key_manager.check_quota():,} credits")
    print(f"📊 Games to scrape: {len(MISSING_GAMES)}")
    print(f"💵 Estimated cost: {len(MISSING_GAMES) * 60} credits")
    
    # Load existing CSV
    print(f"\n📂 Loading existing CSV: {EXISTING_CSV}")
    try:
        existing_df = pd.read_csv(EXISTING_CSV)
        print(f"✅ Loaded {len(existing_df):,} existing props from {existing_df['event_id'].nunique()} games")
    except FileNotFoundError:
        print(f"❌ File not found: {EXISTING_CSV}")
        return
    
    proceed = input(f"\n🚀 Proceed with scraping 2 missing Week 5 games? (yes/no): ")
    if proceed.lower() != 'yes':
        print("❌ Cancelled")
        return
    
    # Scrape missing games
    print("\n" + "="*80)
    print("SCRAPING MISSING GAMES")
    print("="*80)
    
    all_new_props = []
    
    for idx, game in enumerate(MISSING_GAMES, 1):
        print(f"\n[{idx}/{len(MISSING_GAMES)}] {game['away_team']} @ {game['home_team']}")
        print(f"  Event ID: {game['event_id']}")
        
        props = scrape_game_props(game, key_manager)
        
        if props:
            all_new_props.extend(props)
            print(f"  ✅ Collected {len(props)} props")
        else:
            print(f"  ❌ No props found")
        
        time.sleep(1.5)
    
    # Combine and save
    if all_new_props:
        print("\n" + "="*80)
        print("COMBINING AND SAVING")
        print("="*80)
        
        new_props_df = pd.DataFrame(all_new_props)
        print(f"✅ Scraped {len(new_props_df):,} new props")
        
        # Combine with existing
        combined_df = pd.concat([existing_df, new_props_df], ignore_index=True)
        
        # Deduplicate (in case of any overlap)
        before_dedup = len(combined_df)
        combined_df = combined_df.drop_duplicates(subset=['event_id', 'player', 'betting_event'])
        after_dedup = len(combined_df)
        
        if before_dedup > after_dedup:
            print(f"ℹ️  Removed {before_dedup - after_dedup} duplicate props")
        
        # Save
        combined_df.to_csv(OUTPUT_CSV, index=False)
        
        print(f"\n" + "="*80)
        print("SUCCESS!")
        print("="*80)
        print(f"Original props: {len(existing_df):,}")
        print(f"New props added: {len(new_props_df):,}")
        print(f"Total props: {len(combined_df):,}")
        print(f"Total games: {combined_df['event_id'].nunique()}")
        print(f"\n✅ Updated file: {OUTPUT_CSV}")
        
        # Final quota
        print(f"\n💰 Final quota: {key_manager.check_quota():,} credits")
    else:
        print("\n❌ No new props collected")


if __name__ == "__main__":
    main()