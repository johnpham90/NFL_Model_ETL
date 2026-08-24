"""
2025 NFL Player Props Multi-API Key Scraper
=============================================

This module scrapes NFL player props using multiple API keys to maximize
credit usage across accounts. It handles the full 2025 regular season.

Multi-API Key Features:
    - Rotate through multiple API keys automatically
    - Check quota before each request
    - Switch to next key when credits run low
    - Track usage across all keys
    - Combine credit pools for larger scrapes

Week Schedule:
    - Processes Weeks 1-6 of 2025 season
    - Configurable week date ranges
    - Expected game counts per week (accounting for bye weeks)

Markets Scraped:
    - player_pass_tds: Passing Touchdowns
    - player_pass_yds: Passing Yards
    - player_rush_yds: Rushing Yards
    - player_reception_yds: Receiving Yards
    - player_receptions: Receptions
    - player_anytime_td: Anytime Touchdown Scorer

Usage:
    # Add your API keys to API_KEYS list
    API_KEYS = ["key1", "key2", "key3"]
    
    # Run scraper
    python findmissing_prop.py

Output:
    nfl_props_2025_weeks_1_6.csv

API:
    Uses The Odds API (api.the-odds-api.com)
    Multiple keys allow for extended scraping sessions.
"""

import requests
import pandas as pd
import time
from datetime import datetime, timedelta
from typing import List, Dict

# ============================================================================
# CONFIGURATION - ADD ALL YOUR API KEYS HERE
# ============================================================================

API_KEYS = [
    "b8a7d34c506aabef0391c3c318e1bd84",  # Key 1: 2,862 credits
    "aa00bf5d49c703faf14574e3d08bbfb6"           # Key 2: Add your second key
    
    # Add more keys as needed
]

# Remove placeholder keys
API_KEYS = [key for key in API_KEYS if not key.startswith("YOUR_")]

BASE_URL = "https://api.the-odds-api.com/v4"
SPORT = "americanfootball_nfl"
OUTPUT_FILE = "nfl_props_2025_weeks_1_6.csv"

# Markets to scrape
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

# 2025 NFL Season Schedule - UPDATE THESE DATES WITH ACTUAL 2025 DATES!
WEEK_SCHEDULE = [
    {'week': 'Week 1', 'start': '2025-09-04', 'end': '2025-09-09'},
    {'week': 'Week 2', 'start': '2025-09-11', 'end': '2025-09-16'},
    {'week': 'Week 3', 'start': '2025-09-18', 'end': '2025-09-23'},
    {'week': 'Week 4', 'start': '2025-09-25', 'end': '2025-09-30'},
    {'week': 'Week 5', 'start': '2025-10-02', 'end': '2025-10-07'},
    {'week': 'Week 6', 'start': '2025-10-09', 'end': '2025-10-14'},
]

EXPECTED_GAMES = {
    'Week 1': 16, 'Week 2': 16, 'Week 3': 16,
    'Week 4': 16, 'Week 5': 14, 'Week 6': 14,
}

# ============================================================================
# API KEY ROTATION MANAGER
# ============================================================================

class APIKeyManager:
    """Manages multiple API keys and rotates when credits run low."""
    
    def __init__(self, api_keys: List[str]):
        self.api_keys = api_keys
        self.current_index = 0
        self.key_stats = {}
        
        # Initialize stats for each key
        for key in api_keys:
            self.key_stats[key] = self.check_quota(key)
    
    def check_quota(self, api_key: str) -> Dict[str, int]:
        """Check quota for a specific API key."""
        try:
            response = requests.get(
                f"{BASE_URL}/sports",
                params={'apiKey': api_key}
            )
            response.raise_for_status()
            return {
                'remaining': int(response.headers.get('x-requests-remaining', 0)),
                'used': int(response.headers.get('x-requests-used', 0)),
                'key': api_key[-8:]  # Last 8 chars for identification
            }
        except:
            return {'remaining': 0, 'used': 0, 'key': api_key[-8:]}
    
    def get_current_key(self) -> str:
        """Get the current API key."""
        return self.api_keys[self.current_index]
    
    def get_current_quota(self) -> int:
        """Get remaining quota for current key."""
        current_key = self.get_current_key()
        return self.key_stats[current_key]['remaining']
    
    def update_current_quota(self):
        """Refresh quota stats for current key."""
        current_key = self.get_current_key()
        self.key_stats[current_key] = self.check_quota(current_key)
    
    def rotate_to_next_key(self) -> bool:
        """Switch to next API key. Returns True if successful, False if no keys left."""
        self.current_index += 1
        
        if self.current_index >= len(self.api_keys):
            return False  # No more keys available
        
        current_key = self.get_current_key()
        self.update_current_quota()
        
        print(f"\n🔄 SWITCHED TO API KEY #{self.current_index + 1}")
        print(f"   Key: ...{self.key_stats[current_key]['key']}")
        print(f"   Credits: {self.key_stats[current_key]['remaining']:,}")
        
        return True
    
    def get_total_remaining(self) -> int:
        """Get total credits across all keys."""
        return sum(stats['remaining'] for stats in self.key_stats.values())
    
    def should_rotate(self, credits_needed: int = 60) -> bool:
        """Check if we should rotate to next key."""
        current_quota = self.get_current_quota()
        
        # Rotate if less than needed credits for one game
        if current_quota < credits_needed:
            return True
        
        return False
    
    def print_summary(self):
        """Print summary of all API keys."""
        print("\n" + "="*70)
        print("API KEYS SUMMARY")
        print("="*70)
        
        for idx, key in enumerate(self.api_keys, 1):
            stats = self.key_stats[key]
            status = "✅ ACTIVE" if idx - 1 == self.current_index else "⏸️  Standby"
            print(f"Key #{idx} (...{stats['key']}): {stats['remaining']:,} credits {status}")
        
        print(f"\n💰 Total credits available: {self.get_total_remaining():,}")

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

def get_all_games(key_manager):
    """Step 1: Find all games from Weeks 1-6 of 2025 season."""
    print("\n" + "="*70)
    print("STEP 1: Finding all 2025 NFL games (Weeks 1-6)")
    print("="*70)
    
    all_games = []
    
    for week_info in WEEK_SCHEDULE:
        week = week_info['week']
        start = week_info['start']
        end = week_info['end']
        
        # Check if we need to rotate keys
        if key_manager.should_rotate(credits_needed=1):
            key_manager.update_current_quota()
            if key_manager.get_current_quota() < 1:
                if not key_manager.rotate_to_next_key():
                    print(f"\n❌ Out of credits on all API keys!")
                    break
        
        start_dt = datetime.strptime(start, '%Y-%m-%d')
        query_date = (start_dt - timedelta(days=1)).strftime('%Y-%m-%dT12:00:00Z')
        
        url = f"{BASE_URL}/historical/sports/{SPORT}/events"
        params = {
            'apiKey': key_manager.get_current_key(),
            'date': query_date,
            'commenceTimeFrom': f"{start}T00:00:00Z",
            'commenceTimeTo': f"{end}T23:59:59Z"
        }
        
        try:
            response = requests.get(url, params=params)
            response.raise_for_status()
            data = response.json()
            events = data.get('data', [])
            
            for event in events:
                all_games.append({
                    'week': week,
                    'event_id': event['id'],
                    'home_team': event['home_team'],
                    'away_team': event['away_team'],
                    'commence_time': event['commence_time']
                })
            
            print(f"  {week:15s}: {len(events):2d} games")
            time.sleep(0.5)
            
        except Exception as e:
            print(f"  {week:15s}: ERROR - {e}")
    
    print(f"\n✅ Found {len(all_games)} total games")
    return all_games


def scrape_game_props(game, key_manager):
    """Step 2: Scrape props for a single game."""
    event_id = game['event_id']
    commence_time = game['commence_time']
    
    try:
        base_date = datetime.fromisoformat(commence_time.replace('Z', '+00:00'))
    except (ValueError, AttributeError, TypeError):
        print(f"  ❌ Invalid commence_time: {commence_time}")
        return []
    
    query_dates = [
        (base_date - timedelta(days=2)).strftime('%Y-%m-%dT12:00:00Z'),
        (base_date - timedelta(days=1)).strftime('%Y-%m-%dT12:00:00Z'),
        (base_date - timedelta(hours=6)).strftime('%Y-%m-%dT%H:00:00Z'),
    ]
    
    url = f"{BASE_URL}/historical/sports/{SPORT}/events/{event_id}/odds"
    
    for query_date in query_dates:
        # Check if we need to rotate keys (60 credits per historical props request)
        if key_manager.should_rotate(credits_needed=60):
            key_manager.update_current_quota()
            if key_manager.get_current_quota() < 60:
                if not key_manager.rotate_to_next_key():
                    print(f"  ⚠️ Out of credits - skipping game")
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
        except requests.RequestException as e:
            print(f"    Request error: {e}")
            time.sleep(0.5)
        except Exception as e:
            print(f"    Unexpected error: {e}")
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


def scrape_all_games(games, key_manager):
    """Step 2: Scrape props for all games using multiple API keys."""
    print("\n" + "="*70)
    print("STEP 2: Scraping player props (multi-key rotation)")
    print("="*70)
    
    all_props = []
    successful = 0
    failed = 0
    
    for idx, game in enumerate(games, 1):
        week = game['week']
        home = game['home_team']
        away = game['away_team']
        
        # Show current key stats every 10 games
        if idx % 10 == 0:
            key_manager.update_current_quota()
            current_key = key_manager.get_current_key()
            key_id = key_manager.key_stats[current_key]['key']
            remaining = key_manager.key_stats[current_key]['remaining']
            print(f"\n💰 Current key (...{key_id}): {remaining:,} credits")
        
        print(f"\n[{idx}/{len(games)}] {away} @ {home} ({week})")
        
        props = scrape_game_props(game, key_manager)
        
        if props:
            all_props.extend(props)
            successful += 1
            print(f"  ✅ {len(props)} props collected")
        else:
            failed += 1
            print(f"  ❌ No props found")
        
        time.sleep(1.5)
        
        # Save progress every 20 games
        if idx % 20 == 0:
            temp_df = pd.DataFrame(all_props)
            temp_df.to_csv('temp_progress_2025.csv', index=False)
            print(f"\n💾 Progress saved ({len(all_props):,} props so far)")
    
    print(f"\n" + "="*70)
    print(f"SCRAPING COMPLETE")
    print(f"="*70)
    print(f"Games with props: {successful}")
    print(f"Games without props: {failed}")
    print(f"Total props collected: {len(all_props):,}")
    
    return all_props


def save_dataset(props):
    """Step 3: Save and deduplicate."""
    print("\n" + "="*70)
    print("STEP 3: Saving dataset")
    print("="*70)
    
    if not props:
        print("⚠️ No props to save!")
        return pd.DataFrame()
    
    df = pd.DataFrame(props)
    
    print(f"Total props before dedup: {len(df):,}")
    
    if not df.empty and all(col in df.columns for col in ['event_id', 'player', 'betting_event']):
        df = df.drop_duplicates(subset=['event_id', 'player', 'betting_event'])
    
    print(f"Total props after dedup: {len(df):,}")
    print(f"Unique games: {df['event_id'].nunique()}")
    
    df.to_csv(OUTPUT_FILE, index=False)
    print(f"\n✅ Saved to: {OUTPUT_FILE}")
    
    return df


def print_week_summary(df):
    """Print detailed week-by-week summary."""
    if df.empty:
        print("\n⚠️ No data to summarize")
        return
        
    print("\n" + "="*70)
    print("WEEK-BY-WEEK SUMMARY")
    print("="*70)
    
    week_stats = df.groupby('week').agg({
        'event_id': 'nunique',
        'player': 'count'
    }).rename(columns={
        'event_id': 'games',
        'player': 'props'
    })
    
    print(f"\n{'Week':<15} {'Games':<8} {'Expected':<10} {'Missing':<10} {'Props':<10}")
    print("-" * 70)
    
    total_found = 0
    total_expected = 0
    total_props = 0
    
    for week in WEEK_SCHEDULE:
        week_name = week['week']
        if week_name in week_stats.index:
            games = week_stats.loc[week_name, 'games']
            expected = EXPECTED_GAMES.get(week_name, games)
            missing = expected - games
            props = week_stats.loc[week_name, 'props']
            
            status = "✅" if missing == 0 else f"⚠️ "
            print(f"{status} {week_name:<13} {games:<8} {expected:<10} {missing:<10} {props:<10,}")
            
            total_found += games
            total_expected += expected
            total_props += props
        else:
            expected = EXPECTED_GAMES.get(week_name, 0)
            print(f"❌ {week_name:<13} {0:<8} {expected:<10} {expected:<10} {0:<10}")
            total_expected += expected
    
    print("-" * 70)
    print(f"{'TOTAL':<15} {total_found:<8} {total_expected:<10} {total_expected - total_found:<10} {total_props:<10,}")
    
    if total_found == total_expected:
        print(f"\n🎉 ALL GAMES FOUND! Complete dataset!")
    else:
        print(f"\n⚠️  Found {total_found}/{total_expected} games")


# ============================================================================
# MAIN EXECUTION
# ============================================================================

def main():
    print("\n" + "="*70)
    print("2025 NFL PLAYER PROPS - MULTI-KEY SCRAPER")
    print("="*70)
    
    # Check we have at least one API key
    if len(API_KEYS) == 0:
        print("\n❌ ERROR: No API keys configured!")
        print("   Add your API keys to the API_KEYS list at the top of the script")
        return
    
    # Initialize key manager
    key_manager = APIKeyManager(API_KEYS)
    key_manager.print_summary()
    
    # Check total credits
    total_credits = key_manager.get_total_remaining()
    estimated_games = sum(EXPECTED_GAMES.values())
    estimated_cost = estimated_games * 60
    
    print(f"\n💰 Estimated cost: ~{estimated_cost:,} credits")
    print(f"   ({estimated_games} expected games × 60 credits)")
    
    if estimated_cost > total_credits:
        print(f"\n⚠️  WARNING: May not have enough credits!")
        print(f"   Need: {estimated_cost:,}")
        print(f"   Have: {total_credits:,}")
        print(f"   Can scrape: ~{total_credits // 60} games")
    
    proceed = input(f"\n🚀 Proceed with scraping Weeks 1-6? (yes/no): ")
    
    if proceed.lower() != 'yes':
        print("❌ Cancelled")
        return
    
    # Execute
    start_time = time.time()
    
    # Step 1: Get all games
    games = get_all_games(key_manager)
    
    if not games:
        print("❌ No games found!")
        return
    
    # Step 2: Scrape props
    props = scrape_all_games(games, key_manager)
    
    if not props:
        print("❌ No props collected!")
        return
    
    # Step 3: Save
    df = save_dataset(props)
    
    # Step 4: Week-by-week summary
    print_week_summary(df)
    
    # Final stats
    elapsed = time.time() - start_time
    key_manager.print_summary()
    
    print("\n" + "="*70)
    print("FINAL SUMMARY")
    print("="*70)
    print(f"Time elapsed: {elapsed/60:.1f} minutes")
    print(f"Total credits remaining across all keys: {key_manager.get_total_remaining():,}")
    print(f"\n✅ SUCCESS! Dataset saved to: {OUTPUT_FILE}")


if __name__ == "__main__":
    main()