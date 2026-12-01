"""
2023 NFL Player Props Re-Scraper
=================================

This module finds and re-scrapes missing player props from the 2023 NFL
season. It compares the existing CSV against all games to identify gaps.

Process:
    1. Load all 2023 NFL games from API (regular + playoffs)
    2. Compare against existing CSV to find missing props
    3. Re-scrape games with 0 or few props
    4. Parse and format props consistently
    5. Append to existing dataset

Season Coverage:
    - Weeks 1-18: Regular Season (Sept 2023 - Jan 2024)
    - Wild Card, Divisional, Conference, Super Bowl

Features:
    - Identify games with 0 props (completely missing)
    - Identify games with < 20 props (partially scraped)
    - Multiple query date attempts for historical data
    - Consistent output format matching existing CSV

Usage:
    scraper = NFLPropsRescraper(api_key="your_key", existing_csv="props.csv")
    
    # Find all 2023 games
    all_games = scraper.get_all_2023_games()
    
    # Find missing props
    missing = scraper.find_missing_props(all_games, existing_df)
    
    # Re-scrape missing
    new_props = scraper.rescrape_missing(missing)

API:
    Uses The Odds API historical endpoint for past game data.
"""

import os
import requests
import pandas as pd
import time
from datetime import datetime, timedelta
from typing import List, Dict, Any

class NFLPropsRescraper:
    """Find and re-scrape missing 2023 NFL player props."""
    
    def __init__(self, api_key: str, existing_csv: str):
        self.api_key = api_key
        self.base_url = "https://api.the-odds-api.com/v4"
        self.sport = "americanfootball_nfl"
        self.existing_csv = existing_csv
        
        self.market_mapping = {
            'player_rush_yds': 'Rushing Yards',
            'player_tackles_assists': 'Tackles & Assists',
            'player_receptions': 'Receptions',
            'player_pass_tds': 'Passing Touchdowns',
            'player_pass_yds': 'Passing Yards',
            'player_pass_attempts': 'Passing Attempts',
            'player_reception_yds': 'Receiving Yards',
            'player_pass_completions': 'Completions',
            'player_pass_interceptions': 'Interceptions',
            'player_kicking_points': 'Kicking Points',
            'player_rush_attempts': 'Rushing Attempts',
            'player_anytime_td': 'Anytime Touchdown Scorer'
        }
        
        self.default_markets = [
            'player_pass_tds',
            'player_pass_yds',
            'player_rush_yds',
            'player_reception_yds',
            'player_receptions',
            'player_anytime_td'
        ]
    
    def check_quota(self) -> Dict[str, int]:
        """Check remaining API quota."""
        url = f"{self.base_url}/sports"
        params = {'apiKey': self.api_key}
        
        try:
            response = requests.get(url, params=params)
            response.raise_for_status()
            return {
                'remaining': int(response.headers.get('x-requests-remaining', 0)),
                'used': int(response.headers.get('x-requests-used', 0))
            }
        except Exception as e:
            return {'remaining': 0, 'used': 0}
    
    def get_all_2023_games(self):
        """Get ALL games from 2023 NFL season."""
        
        week_ranges = [
            {'week': 'Week 1', 'start': '2023-09-07', 'end': '2023-09-12'},
            {'week': 'Week 2', 'start': '2023-09-14', 'end': '2023-09-19'},
            {'week': 'Week 3', 'start': '2023-09-21', 'end': '2023-09-26'},
            {'week': 'Week 4', 'start': '2023-09-28', 'end': '2023-10-03'},
            {'week': 'Week 5', 'start': '2023-10-05', 'end': '2023-10-10'},
            {'week': 'Week 6', 'start': '2023-10-12', 'end': '2023-10-17'},
            {'week': 'Week 7', 'start': '2023-10-19', 'end': '2023-10-24'},
            {'week': 'Week 8', 'start': '2023-10-26', 'end': '2023-10-31'},
            {'week': 'Week 9', 'start': '2023-11-02', 'end': '2023-11-07'},
            {'week': 'Week 10', 'start': '2023-11-09', 'end': '2023-11-14'},
            {'week': 'Week 11', 'start': '2023-11-16', 'end': '2023-11-21'},
            {'week': 'Week 12', 'start': '2023-11-23', 'end': '2023-11-28'},
            {'week': 'Week 13', 'start': '2023-11-30', 'end': '2023-12-05'},
            {'week': 'Week 14', 'start': '2023-12-07', 'end': '2023-12-12'},
            {'week': 'Week 15', 'start': '2023-12-14', 'end': '2023-12-19'},
            {'week': 'Week 16', 'start': '2023-12-21', 'end': '2023-12-26'},
            {'week': 'Week 17', 'start': '2023-12-28', 'end': '2024-01-01'},
            {'week': 'Week 18', 'start': '2024-01-06', 'end': '2024-01-08'},
            {'week': 'Wild Card', 'start': '2024-01-13', 'end': '2024-01-16'},
            {'week': 'Divisional', 'start': '2024-01-20', 'end': '2024-01-22'},
            {'week': 'Conference', 'start': '2024-01-28', 'end': '2024-01-29'},
            {'week': 'Super Bowl', 'start': '2024-02-11', 'end': '2024-02-12'},
        ]
        
        all_games = []
        
        print("\n" + "="*70)
        print("🔍 STEP 1: Finding ALL games from 2023 season")
        print("="*70)
        
        for week_info in week_ranges:
            week = week_info['week']
            start = week_info['start']
            end = week_info['end']
            
            start_dt = datetime.strptime(start, '%Y-%m-%d')
            query_date = (start_dt - timedelta(days=1)).strftime('%Y-%m-%dT12:00:00Z')
            
            url = f"{self.base_url}/historical/sports/{self.sport}/events"
            params = {
                'apiKey': self.api_key,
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
                
                print(f"  {week}: {len(events)} games")
                time.sleep(0.5)
                
            except Exception as e:
                print(f"  {week}: Error - {str(e)}")
        
        print(f"\n✅ Total games found: {len(all_games)}")
        return pd.DataFrame(all_games)
    
    def find_missing_props(self, all_games_df, existing_csv_df):
        """Compare all games vs CSV to find which have 0 or few props."""
        print("\n" + "="*70)
        print("🔍 STEP 2: Comparing games to find missing props")
        print("="*70)
        
        props_count = existing_csv_df.groupby('event_id').size().reset_index(name='prop_count')
        comparison = all_games_df.merge(props_count, on='event_id', how='left')
        comparison['prop_count'] = comparison['prop_count'].fillna(0)
        
        missing_props = comparison[comparison['prop_count'] < 20].copy()
        
        print(f"\nTotal games found: {len(all_games_df)}")
        print(f"Games in CSV: {len(props_count)}")
        print(f"Games with <20 props: {len(missing_props)}")
        print(f"Games with 0 props: {len(missing_props[missing_props['prop_count'] == 0])}")
        
        print(f"\n📋 Games needing re-scraping by week:")
        for week in sorted(missing_props['week'].unique(), key=lambda x: (
            0 if x.startswith('Week') else 1,
            int(x.split()[1]) if x.startswith('Week') else 0
        )):
            week_missing = missing_props[missing_props['week'] == week]
            zero_props = len(week_missing[week_missing['prop_count'] == 0])
            total = len(week_missing)
            print(f"  {week:15s}: {total:2d} games ({zero_props} with 0 props)")
        
        return missing_props
    
    def get_event_props(self, event_id: str, date: str, markets: List[str]) -> Dict[str, Any]:
        """Get player props for a specific event."""
        url = f"{self.base_url}/historical/sports/{self.sport}/events/{event_id}/odds"
        
        base_date = datetime.fromisoformat(date.replace('Z', '+00:00'))
        query_dates = [
            (base_date - timedelta(days=2)).strftime('%Y-%m-%dT12:00:00Z'),
            (base_date - timedelta(days=1)).strftime('%Y-%m-%dT12:00:00Z'),
            (base_date - timedelta(hours=6)).strftime('%Y-%m-%dT%H:00:00Z'),
        ]
        
        for query_date in query_dates:
            params = {
                'apiKey': self.api_key,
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
                    return data
                
                time.sleep(0.5)
            except:
                time.sleep(0.5)
        
        return {}
    
    def parse_props(self, event_data: Dict[str, Any], week_label: str) -> List[Dict[str, Any]]:
        """Parse API response into flat records."""
        records = []
        
        if 'data' not in event_data:
            return records
        
        game = event_data['data']
        
        for bookmaker in game.get('bookmakers', []):
            if bookmaker['key'] != 'draftkings':
                continue
            
            for market in bookmaker.get('markets', []):
                market_key = market.get('key', '')
                betting_event = self.market_mapping.get(market_key, market_key)
                
                player_data = {}
                for outcome in market.get('outcomes', []):
                    player_name = outcome.get('description', outcome.get('name', ''))
                    
                    if player_name not in player_data:
                        player_data[player_name] = {
                            'week': week_label,
                            'event_id': game.get('id', ''),
                            'sport_key': game.get('sport_key', ''),
                            'sport_title': game.get('sport_title', ''),
                            'home_team': game.get('home_team', ''),
                            'away_team': game.get('away_team', ''),
                            'commence_time': game.get('commence_time', ''),
                            'bookmaker_key': bookmaker.get('key', ''),
                            'bookmaker_title': bookmaker.get('title', ''),
                            'bookmaker_last_update': bookmaker.get('last_update', ''),
                            'market_key': market_key,
                            'market_last_update': market.get('last_update', ''),
                            'betting_event': betting_event,
                            'player_name': player_name,
                            'prop_line': outcome.get('point'),
                            'over_odds': None,
                            'under_odds': None,
                            'over_price': None,
                            'under_price': None
                        }
                    
                    outcome_name = outcome.get('name', '').lower()
                    if outcome_name == 'over':
                        player_data[player_name]['over_odds'] = outcome.get('price')
                        player_data[player_name]['over_price'] = outcome.get('price')
                    elif outcome_name == 'under':
                        player_data[player_name]['under_odds'] = outcome.get('price')
                        player_data[player_name]['under_price'] = outcome.get('price')
                    elif outcome_name == 'yes':
                        player_data[player_name]['over_odds'] = outcome.get('price')
                        player_data[player_name]['over_price'] = outcome.get('price')
                        player_data[player_name]['prop_line'] = 0.5
                
                records.extend(player_data.values())
        
        return records
    
    def rescrape_missing_games(self, missing_games_df, markets=None):
        """Re-scrape games with missing props."""
        if markets is None:
            markets = self.default_markets
        
        print("\n" + "="*70)
        print("🔄 STEP 3: Re-scraping games with missing props")
        print("="*70)
        
        all_new_records = []
        successful = 0
        failed = 0
        
        for idx, row in missing_games_df.iterrows():
            week = row['week']
            event_id = row['event_id']
            home_team = row['home_team']
            away_team = row['away_team']
            commence_time = row['commence_time']
            current_props = row.get('prop_count', 0)
            
            print(f"\n[{idx+1}/{len(missing_games_df)}] {away_team} @ {home_team} ({week})")
            print(f"  Event ID: {event_id}")
            print(f"  Current props: {int(current_props)}")
            
            event_data = self.get_event_props(event_id, commence_time, markets)
            
            if not event_data or 'data' not in event_data:
                failed += 1
                print(f"  ❌ No data found")
                continue
            
            records = self.parse_props(event_data, week)
            all_new_records.extend(records)
            
            if len(records) > 0:
                successful += 1
                print(f"  ✅ {len(records)} prop lines collected")
            
            time.sleep(1.5)
        
        print(f"\n" + "="*70)
        print(f"📊 RESCRAPING SUMMARY")
        print(f"="*70)
        print(f"Games attempted: {len(missing_games_df)}")
        print(f"Games with new data: {successful}")
        print(f"Games still missing: {failed}")
        print(f"Total new prop lines: {len(all_new_records)}")
        
        return pd.DataFrame(all_new_records)


# MAIN EXECUTION
if __name__ == "__main__":
    API_KEY = os.environ["ODDS_API_KEY"]
    EXISTING_CSV = "nfl_props_2023_COMPLETE.csv"
    
    scraper = NFLPropsRescraper(API_KEY, EXISTING_CSV)
    
    # Check quota
    quota = scraper.check_quota()
    print(f"\n💰 Starting quota: {quota['remaining']:,} credits")
    
    # Step 1: Get all games
    all_games_df = scraper.get_all_2023_games()
    
    # Step 2: Find missing
    existing_df = pd.read_csv(EXISTING_CSV)
    missing_games_df = scraper.find_missing_props(all_games_df, existing_df)
    
    if len(missing_games_df) == 0:
        print("\n✅ No missing games!")
    else:
        print(f"\n🎯 Found {len(missing_games_df)} games to re-scrape")
        print(f"   - {len(missing_games_df[missing_games_df['prop_count'] == 0])} with 0 props")
        print(f"   - {len(missing_games_df[missing_games_df['prop_count'] > 0])} with 1-19 props")
        
        # Calculate costs for different options
        all_games_cost = len(missing_games_df) * 60
        existing_props_cost = len(missing_games_df[missing_games_df['prop_count'] > 0]) * 60
        
        print(f"\n💰 SCRAPING OPTIONS:")
        print(f"   Option 1: All {len(missing_games_df)} games = ~{all_games_cost:,} credits")
        print(f"   Option 2: Only {len(missing_games_df[missing_games_df['prop_count'] > 0])} games with existing props = ~{existing_props_cost:,} credits")
        print(f"   Current quota: {quota['remaining']:,} credits")
        
        if all_games_cost > quota['remaining']:
            max_games = quota['remaining'] // 60
            print(f"\n⚠️  WARNING: Not enough credits for all games!")
            print(f"   You can scrape up to {max_games} games with current quota")
        
        choice = input(f"\nChoose option (1=all, 2=existing props only, 3=custom limit, n=cancel): ")
        
        if choice == '1':
            # Scrape all games
            if all_games_cost > quota['remaining']:
                print(f"\n⚠️  Insufficient credits. Need {all_games_cost - quota['remaining']:,} more.")
                proceed = False
            else:
                print(f"\n✅ Scraping all {len(missing_games_df)} games...")
                proceed = True
        elif choice == '2':
            # Filter to only games with existing props
            print(f"\n💡 Filtering to only games with existing props...")
            missing_games_df = missing_games_df[missing_games_df['prop_count'] > 0]
            estimated_cost = len(missing_games_df) * 60
            print(f"   Will scrape {len(missing_games_df)} games (~{estimated_cost:,} credits)")
            proceed = True
        elif choice == '3':
            # Custom limit
            max_possible = quota['remaining'] // 60
            limit = int(input(f"Enter number of games to scrape (max {max_possible}): "))
            if limit > max_possible:
                print(f"Limiting to {max_possible} games due to quota")
                limit = max_possible
            missing_games_df = missing_games_df.head(limit)
            print(f"\n✅ Will scrape first {len(missing_games_df)} games...")
            proceed = True
        else:
            proceed = False
            print("\n❌ Cancelled")
        
        if proceed:
            new_props_df = scraper.rescrape_missing_games(missing_games_df)
            
            if not new_props_df.empty:
                combined_df = pd.concat([existing_df, new_props_df], ignore_index=True)
                
                if 'player_name' in combined_df.columns:
                    combined_df = combined_df.drop_duplicates(
                        subset=['event_id', 'player_name', 'betting_event']
                    )
                
                output_file = 'nfl_props_2023_COMPLETE.csv'
                combined_df.to_csv(output_file, index=False)
                
                print(f"\n✅ SUCCESS!")
                print(f"Original props: {len(existing_df):,}")
                print(f"New props added: {len(new_props_df):,}")
                print(f"Total props: {len(combined_df):,}")
                print(f"Saved to: {output_file}")
            else:
                print(f"\n❌ No new data found")
    
    quota = scraper.check_quota()
    print(f"\n💰 Final quota: {quota['remaining']:,} credits\n")