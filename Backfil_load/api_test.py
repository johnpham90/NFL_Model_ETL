"""
NFL Player Props Re-Scraper (Enhanced Markets)
================================================

This module re-scrapes player props for games that have fewer than 20 props
using additional markets not included in the original scrape.

Enhanced Market List:
    Original Markets:
        - player_pass_tds, player_pass_yds
        - player_rush_yds, player_reception_yds
        - player_receptions, player_anytime_td
    
    Additional Markets:
        - player_pass_completions, player_pass_attempts
        - player_pass_interceptions, player_rush_attempts
        - player_1st_td, player_last_td
        - player_tackles_assists, player_kicking_points

Features:
    - Identify games with low prop counts (< 20)
    - Re-scrape with expanded market list
    - Merge new props with existing data
    - Output enhanced CSV file

Usage:
    # Automatically processes games with < 20 props
    python api_test.py

Input/Output:
    Input: nfl_props_2023_FRESH.csv
    Output: nfl_props_2023_ENHANCED.csv

API:
    Uses The Odds API historical endpoint.
    API key required for access.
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

API_KEY = os.environ["ODDS_API_KEY"]
BASE_URL = "https://api.the-odds-api.com/v4"
SPORT = "americanfootball_nfl"
INPUT_FILE = "nfl_props_2023_FRESH.csv"
OUTPUT_FILE = "nfl_props_2023_ENHANCED.csv"

# Original markets
ORIGINAL_MARKETS = [
    'player_pass_tds',
    'player_pass_yds',
    'player_rush_yds',
    'player_reception_yds',
    'player_receptions',
    'player_anytime_td'
]

# Additional markets to try
ADDITIONAL_MARKETS = [
    'player_pass_completions',
    'player_pass_attempts',
    'player_pass_interceptions',
    'player_rush_attempts',
    'player_1st_td',
    'player_last_td',
    'player_tackles_assists',
    'player_kicking_points'
]

# All markets combined
ALL_MARKETS = ORIGINAL_MARKETS + ADDITIONAL_MARKETS

# Market name mapping
MARKET_NAMES = {
    'player_rush_yds': 'Rushing Yards',
    'player_receptions': 'Receptions',
    'player_pass_tds': 'Passing Touchdowns',
    'player_pass_yds': 'Passing Yards',
    'player_reception_yds': 'Receiving Yards',
    'player_anytime_td': 'Anytime Touchdown Scorer',
    'player_pass_completions': 'Completions',
    'player_pass_attempts': 'Passing Attempts',
    'player_pass_interceptions': 'Interceptions',
    'player_rush_attempts': 'Rushing Attempts',
    'player_1st_td': 'First Touchdown Scorer',
    'player_last_td': 'Last Touchdown Scorer',
    'player_tackles_assists': 'Tackles & Assists',
    'player_kicking_points': 'Kicking Points'
}

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

def check_quota():
    """Check remaining API quota."""
    try:
        response = requests.get(f"{BASE_URL}/sports", params={'apiKey': API_KEY})
        response.raise_for_status()
        return {
            'remaining': int(response.headers.get('x-requests-remaining', 0)),
            'used': int(response.headers.get('x-requests-used', 0))
        }
    except:
        return {'remaining': 0, 'used': 0}


def get_low_prop_games(df, threshold=20):
    """Identify games with fewer than threshold props."""
    props_per_game = df.groupby(['event_id', 'week', 'home_team', 'away_team', 'commence_time']).size().reset_index(name='prop_count')
    low_prop_games = props_per_game[props_per_game['prop_count'] < threshold].copy()
    low_prop_games = low_prop_games.sort_values('prop_count')
    return low_prop_games


def scrape_game_props_all_markets(event_id, commence_time, markets):
    """Scrape props with all markets for a single game."""
    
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
        params = {
            'apiKey': API_KEY,
            'date': query_date,
            'bookmakers': 'draftkings',
            'markets': ','.join(markets),
            'oddsFormat': 'american'
        }
        
        try:
            response = requests.get(url, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()
            
            if 'data' in data and data['data'].get('bookmakers'):
                return data['data']
            
            time.sleep(0.5)
        except Exception as e:
            print(f"    Query attempt failed: {e}")
            time.sleep(0.5)
    
    return None


def parse_props(game_data, week_label):
    """Parse API response into flat records."""
    records = []
    
    if not game_data:
        return records
    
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
                        'market_key': market_key,
                        'betting_event': betting_event,
                        'player_name': player_name,
                        'prop_line': outcome.get('point'),
                        'over_price': None,
                        'under_price': None
                    }
                
                outcome_name = outcome.get('name', '').lower()
                if outcome_name in ['over', 'yes']:
                    player_props[player_name]['over_price'] = outcome.get('price')
                elif outcome_name == 'under':
                    player_props[player_name]['under_price'] = outcome.get('price')
            
            records.extend(player_props.values())
    
    return records


def rescrape_with_all_markets(low_prop_games):
    """Re-scrape games with all available markets."""
    print("\n" + "="*70)
    print("RE-SCRAPING LOW-PROP GAMES WITH ADDITIONAL MARKETS")
    print("="*70)
    
    all_new_props = []
    results = []
    
    for idx, row in low_prop_games.iterrows():
        week = row['week']
        event_id = row['event_id']
        home = row['home_team']
        away = row['away_team']
        commence_time = row['commence_time']
        current_props = row['prop_count']
        
        print(f"\n[{idx+1}/{len(low_prop_games)}] {away} @ {home} ({week})")
        print(f"  Event ID: {event_id}")
        print(f"  Current props: {int(current_props)}")
        print(f"  Trying {len(ALL_MARKETS)} markets...")
        
        game_data = scrape_game_props_all_markets(event_id, commence_time, ALL_MARKETS)
        
        if not game_data:
            print(f"  ❌ No data found")
            results.append({
                'event_id': event_id,
                'week': week,
                'home_team': home,
                'away_team': away,
                'old_props': current_props,
                'new_props': 0,
                'markets_found': []
            })
            time.sleep(1.5)
            continue
        
        props = parse_props(game_data, week)
        
        # Count markets found
        markets_found = []
        if game_data.get('bookmakers'):
            for bookmaker in game_data['bookmakers']:
                for market in bookmaker.get('markets', []):
                    market_key = market.get('key')
                    if market_key and market_key not in markets_found:
                        markets_found.append(market_key)
        
        all_new_props.extend(props)
        
        print(f"  ✅ {len(props)} props collected")
        print(f"  📊 Markets found: {', '.join(markets_found) if markets_found else 'none'}")
        
        results.append({
            'event_id': event_id,
            'week': week,
            'home_team': home,
            'away_team': away,
            'old_props': current_props,
            'new_props': len(props),
            'markets_found': markets_found
        })
        
        time.sleep(1.5)
    
    return all_new_props, results


def print_results_summary(results):
    """Print summary of re-scraping results."""
    print("\n" + "="*70)
    print("RE-SCRAPING RESULTS SUMMARY")
    print("="*70)
    
    results_df = pd.DataFrame(results)
    results_df['improvement'] = results_df['new_props'] - results_df['old_props']
    
    improved = results_df[results_df['improvement'] > 0]
    no_change = results_df[results_df['improvement'] == 0]
    
    print(f"\nGames with improvement: {len(improved)}")
    print(f"Games with no change: {len(no_change)}")
    
    if len(improved) > 0:
        print(f"\n✅ Games that improved:")
        print("-" * 70)
        for idx, row in improved.iterrows():
            print(f"{row['week']:15s} {row['away_team']:25s} @ {row['home_team']:25s}")
            print(f"  Props: {int(row['old_props'])} → {int(row['new_props'])} (+{int(row['improvement'])})")
            print(f"  Markets: {', '.join(row['markets_found'])}")
    
    if len(no_change) > 0:
        print(f"\n❌ Games with no improvement:")
        print("-" * 70)
        for idx, row in no_change.iterrows():
            print(f"{row['week']:15s} {row['away_team']:25s} @ {row['home_team']:25s}: {int(row['old_props'])} props")


# ============================================================================
# MAIN EXECUTION
# ============================================================================

def main():
    print("\n" + "="*70)
    print("ENHANCE LOW-PROP GAMES WITH ADDITIONAL MARKETS")
    print("="*70)
    
    # Check quota
    quota = check_quota()
    print(f"\n💰 Starting quota: {quota['remaining']:,} credits")
    
    # Load existing data
    df = pd.read_csv(INPUT_FILE)
    print(f"\n📊 Loaded {len(df):,} props from {INPUT_FILE}")
    print(f"   Covering {df['event_id'].nunique()} games")
    
    # Find low-prop games
    low_prop_games = get_low_prop_games(df, threshold=20)
    print(f"\n🎯 Found {len(low_prop_games)} games with <20 props")
    
    if len(low_prop_games) == 0:
        print("✅ No games need enhancement!")
        return
    
    # Estimate cost
    # Using ALL_MARKETS (14 markets) instead of 6
    # Cost = 10 (historical) × 14 (markets) × 1 (region) = 140 per game
    estimated_cost = len(low_prop_games) * 140
    print(f"\n💰 Estimated cost: ~{estimated_cost:,} credits")
    print(f"   ({len(low_prop_games)} games × 140 credits)")
    print(f"   Using {len(ALL_MARKETS)} markets instead of {len(ORIGINAL_MARKETS)}")
    
    if estimated_cost > quota['remaining']:
        print(f"\n⚠️  WARNING: Not enough credits!")
        print(f"   Need: {estimated_cost:,}")
        print(f"   Have: {quota['remaining']:,}")
        max_games = quota['remaining'] // 140
        print(f"   Can scrape up to {max_games} games")
        
        proceed = input(f"\nProceed with first {max_games} games? (yes/no): ")
        if proceed.lower() != 'yes':
            print("❌ Cancelled")
            return
        low_prop_games = low_prop_games.head(max_games)
    else:
        proceed = input(f"\n🚀 Proceed with re-scraping {len(low_prop_games)} games? (yes/no): ")
        if proceed.lower() != 'yes':
            print("❌ Cancelled")
            return
    
    # Re-scrape with all markets
    new_props, results = rescrape_with_all_markets(low_prop_games)
    
    # Print results
    print_results_summary(results)
    
    # Combine with existing data
    if len(new_props) > 0:
        new_props_df = pd.DataFrame(new_props)
        combined_df = pd.concat([df, new_props_df], ignore_index=True)
        
        # Deduplicate
        combined_df = combined_df.drop_duplicates(subset=['event_id', 'player_name', 'betting_event'])
        
        # Save
        combined_df.to_csv(OUTPUT_FILE, index=False)
        
        print(f"\n" + "="*70)
        print("FINAL SUMMARY")
        print("="*70)
        print(f"Original props: {len(df):,}")
        print(f"New props added: {len(new_props):,}")
        print(f"Total after dedup: {len(combined_df):,}")
        print(f"Net new props: {len(combined_df) - len(df):,}")
        print(f"\n✅ Saved to: {OUTPUT_FILE}")
    else:
        print(f"\n❌ No new props collected")
    
    # Final quota
    final_quota = check_quota()
    print(f"\n💰 Credits used: {quota['remaining'] - final_quota['remaining']:,}")
    print(f"💰 Credits remaining: {final_quota['remaining']:,}")


if __name__ == "__main__":
    main()