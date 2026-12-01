"""
NFL Player Props Efficient Scraper
===================================

This module provides an efficient, de-duplicated scraper for NFL player
props from The Odds API. It tracks processed events to avoid redundant
API calls.

Features:
    - De-duplication: Track seen event IDs to avoid re-processing
    - Full API data: Capture all available fields from API response
    - Rate limiting: Automatic handling of API rate limits
    - Retry logic: Automatic retries on transient failures
    - Quota tracking: Monitor API credit usage

Output Fields:
    - week: Week label ("Week 1", "Week 2", etc.)
    - event_id: Unique game identifier
    - sport_key, sport_title: Sport metadata
    - home_team, away_team: Team names
    - commence_time: Game start time (ISO format)
    - bookmaker_key, bookmaker_title: Sportsbook info
    - market_key, betting_event: Prop type
    - player: Player name
    - prop_line: Line value (e.g., 249.5 yards)
    - over_odds, under_odds: American odds
    - over_price, under_price: Same as odds (for compatibility)

Usage:
    scraper = NFLPropsToCSV(api_key="your_key")
    
    # Check quota
    quota = scraper.check_quota()
    
    # Get historical events
    events = scraper.get_historical_events(date="2023-09-10")
    
    # Get props for event
    props = scraper.get_event_props(event_id, date, markets)

API:
    Uses The Odds API (api.the-odds-api.com)
    Both current and historical endpoints supported.
"""

import os
import requests
import pandas as pd
import time
from datetime import datetime, timedelta
from typing import List, Dict, Any, Optional, Set

class NFLPropsToCSV:
    """Efficient scraper that gets all games without duplicates."""
    
    def __init__(self, api_key: str):
        self.api_key = api_key
        self.base_url = "https://api.the-odds-api.com/v4"
        self.sport = "americanfootball_nfl"
        self.seen_events: Set[str] = set()  # Track processed event IDs
        
        # Market key to betting event name mapping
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
        
        # Default markets to collect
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
                'used': int(response.headers.get('x-requests-used', 0)),
                'last': int(response.headers.get('x-requests-last', 0))
            }
        except Exception as e:
            print(f"Error checking quota: {e}")
            return {'remaining': 0, 'used': 0, 'last': 0}
    
    def get_historical_events(self, date: str, commence_from: str = None, commence_to: str = None) -> List[Dict[str, Any]]:
        """Get all NFL events for a specific date, with optional filtering by commence time."""
        url = f"{self.base_url}/historical/sports/{self.sport}/events"
        params = {'apiKey': self.api_key, 'date': date}
        
        # Add commence time filters if provided
        if commence_from:
            params['commenceTimeFrom'] = commence_from
        if commence_to:
            params['commenceTimeTo'] = commence_to
        
        try:
            response = requests.get(url, params=params)
            response.raise_for_status()
            data = response.json()
            
            events = data.get('data', [])
            print(f"  Found {len(events)} events")
            return events
            
        except Exception as e:
            print(f"  Error getting events: {e}")
            return []
    
    def get_event_props(self, event_id: str, date: str, markets: List[str]) -> Dict[str, Any]:
        """Get player props for a specific event."""
        url = f"{self.base_url}/historical/sports/{self.sport}/events/{event_id}/odds"
        params = {
            'apiKey': self.api_key,
            'date': date,
            'bookmakers': 'draftkings',
            'markets': ','.join(markets),
            'oddsFormat': 'american'
        }
        
        max_retries = 3
        for attempt in range(max_retries):
            try:
                response = requests.get(url, params=params, timeout=30)
                
                if response.status_code == 429:
                    wait_time = 5 * (attempt + 1)
                    print(f"    ⚠️  Rate limited. Waiting {wait_time}s...")
                    time.sleep(wait_time)
                    continue
                
                response.raise_for_status()
                
                last_cost = int(response.headers.get('x-requests-last', 0))
                remaining = int(response.headers.get('x-requests-remaining', 0))
                print(f"    Cost: {last_cost} | Remaining: {remaining}")
                
                return response.json()
                
            except requests.exceptions.Timeout:
                if attempt < max_retries - 1:
                    time.sleep(2)
            except requests.exceptions.RequestException as e:
                print(f"    ⚠️  Request error: {e}")
                if attempt < max_retries - 1:
                    time.sleep(2)
            except Exception as e:
                print(f"    ❌ Unexpected error: {e}")
                break
        
        return {}
    
    def parse_props(self, event_data: Dict[str, Any], week_label: str) -> List[Dict[str, Any]]:
        """Parse API response into flat records - one row per prop with ALL API data."""
        records = []
        
        if 'data' not in event_data:
            return records
        
        game = event_data['data']
        
        # Game-level data
        event_id = game.get('id', '')
        sport_key = game.get('sport_key', '')
        sport_title = game.get('sport_title', '')
        home_team = game.get('home_team', '')
        away_team = game.get('away_team', '')
        commence_time = game.get('commence_time', '')
        
        for bookmaker in game.get('bookmakers', []):
            if bookmaker['key'] != 'draftkings':
                continue
            
            # Bookmaker-level data
            bookmaker_key = bookmaker.get('key', '')
            bookmaker_title = bookmaker.get('title', '')
            bookmaker_last_update = bookmaker.get('last_update', '')
            
            for market in bookmaker.get('markets', []):
                # Market-level data
                market_key = market.get('key', '')
                market_last_update = market.get('last_update', '')
                betting_event = self.market_mapping.get(market_key, market_key)
                
                # Group outcomes by player
                player_data = {}
                for outcome in market.get('outcomes', []):
                    player_name = outcome.get('description', outcome.get('name', ''))
                    
                    if player_name not in player_data:
                        player_data[player_name] = {
                            # Week identifier
                            'week': week_label,
                            
                            # Game data
                            'event_id': event_id,
                            'sport_key': sport_key,
                            'sport_title': sport_title,
                            'home_team': home_team,
                            'away_team': away_team,
                            'commence_time': commence_time,
                            
                            # Bookmaker data
                            'bookmaker_key': bookmaker_key,
                            'bookmaker_title': bookmaker_title,
                            'bookmaker_last_update': bookmaker_last_update,
                            
                            # Market data
                            'market_key': market_key,
                            'market_last_update': market_last_update,
                            'betting_event': betting_event,
                            
                            # Player/outcome data
                            'player': player_name,
                            'prop_line': outcome.get('point'),
                            'over_odds': None,
                            'under_odds': None,
                            'over_price': None,
                            'under_price': None
                        }
                    
                    # Populate over/under based on outcome name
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
    
    def get_week_date_ranges(self) -> List[Dict[str, Any]]:
        """
        Get date ranges for each week to catch ALL games.
        Uses Thursday-Wednesday ranges to capture Thu/Sun/Mon games.
        """
        return [
              {'week': 'Week 1', 'start': '2023-09-07', 'end': '2023-09-13'},
            {'week': 'Week 2', 'start': '2023-09-14', 'end': '2023-09-20'},
            {'week': 'Week 3', 'start': '2023-09-21', 'end': '2023-09-27'},
            {'week': 'Week 4', 'start': '2023-09-28', 'end': '2023-10-04'},
            {'week': 'Week 5', 'start': '2023-10-05', 'end': '2023-10-11'},
            {'week': 'Week 6', 'start': '2023-10-12', 'end': '2023-10-18'},
            {'week': 'Week 7', 'start': '2023-10-19', 'end': '2023-10-25'},
            {'week': 'Week 8', 'start': '2023-10-26', 'end': '2023-11-01'},
            {'week': 'Week 9', 'start': '2023-11-02', 'end': '2023-11-08'},
            {'week': 'Week 10', 'start': '2023-11-09', 'end': '2023-11-15'},
            {'week': 'Week 11', 'start': '2023-11-16', 'end': '2023-11-22'},
            {'week': 'Week 12', 'start': '2023-11-23', 'end': '2023-11-29'},
            {'week': 'Week 13', 'start': '2023-11-30', 'end': '2023-12-06'},
            {'week': 'Week 14', 'start': '2023-12-07', 'end': '2023-12-13'},
            {'week': 'Week 15', 'start': '2023-12-14', 'end': '2023-12-20'},
            {'week': 'Week 16', 'start': '2023-12-21', 'end': '2023-12-27'},
            {'week': 'Week 17', 'start': '2023-12-28', 'end': '2024-01-03'},
            {'week': 'Week 18', 'start': '2024-01-04', 'end': '2024-01-10'},
            {'week': 'Wild Card', 'start': '2024-01-11', 'end': '2024-01-17'},
            {'week': 'Divisional', 'start': '2024-01-18', 'end': '2024-01-24'},
            {'week': 'Conference', 'start': '2024-01-25', 'end': '2024-01-31'},
            {'week': 'Super Bowl', 'start': '2024-02-08', 'end': '2024-02-14'},
        ]
    
    def scrape_week_range(self, week_info: Dict[str, Any], markets: List[str]) -> List[Dict[str, Any]]:
        """
        Scrape all games in a week using commence time filters.
        Uses adaptive query dates: early for most weeks, close to game time for late season.
        """
        week_label = week_info['week']
        start_date = week_info['start']
        end_date = week_info['end']
        
        print(f"\n{'='*70}")
        print(f"📅 {week_label} ({start_date} to {end_date})")
        print(f"{'='*70}")
        
        # ADAPTIVE QUERY STRATEGY:
        # For Weeks 17-18 and playoffs, query closer to game time (props posted late)
        # For other weeks, query day before week starts
        if week_label in ['Week 17', 'Week 18', 'Wild Card', 'Divisional', 'Conference', 'Super Bowl']:
            # For late season/playoffs: query using END of week range (closer to games)
            end_dt = datetime.strptime(end_date, '%Y-%m-%d')
            query_dt = end_dt - timedelta(days=1)
            query_date = query_dt.strftime('%Y-%m-%dT23:59:59Z')
            print(f"  🎯 Late season strategy: Querying near end of week for better prop availability")
        else:
            # For regular weeks: query day before start
            start_dt = datetime.strptime(start_date, '%Y-%m-%d')
            query_dt = start_dt - timedelta(days=1)
            query_date = query_dt.strftime('%Y-%m-%dT23:59:59Z')
        
        commence_from = f"{start_date}T00:00:00Z"
        commence_to = f"{end_date}T23:59:59Z"
        
        print(f"  Query Date: {query_date}")
        print(f"  Filtering: {commence_from} to {commence_to}")
        
        # Get all events that commence within this week
        events = self.get_historical_events(query_date, commence_from, commence_to)
        
        if not events:
            print(f"  ⚠️  No events found")
            return []
        
        # Log all games found
        print(f"\n  📋 Games found by API:")
        for i, event in enumerate(events, 1):
            game_time = event.get('commence_time', 'Unknown')
            print(f"    {i}. {event['away_team']} @ {event['home_team']} ({game_time})")
        
        # Filter out duplicates and already-seen events
        new_events = []
        skipped_events = []
        for event in events:
            event_id = event['id']
            if event_id not in self.seen_events:
                new_events.append(event)
                self.seen_events.add(event_id)
            else:
                skipped_events.append(event)
        
        if skipped_events:
            print(f"\n  ℹ️  Skipped {len(skipped_events)} duplicate games:")
            for event in skipped_events:
                print(f"    - {event['away_team']} @ {event['home_team']}")
        
        if not new_events:
            print(f"  ℹ️  All events already processed")
            return []
        
        print(f"\n  🎯 Processing {len(new_events)} unique games:")
        
        all_records = []
        
        # Process each unique event
        for i, event in enumerate(new_events, 1):
            event_id = event['id']
            home_team = event['home_team']
            away_team = event['away_team']
            commence_time = event.get('commence_time', 'Unknown')
            
            print(f"\n  [{i}/{len(new_events)}] {away_team} @ {home_team}")
            print(f"    Event ID: {event_id}")
            print(f"    Commence: {commence_time}")
            
            event_data = self.get_event_props(event_id, query_date, markets)
            
            if not event_data or 'data' not in event_data:
                print(f"    ⚠️  No prop data available")
                continue
            
            records = self.parse_props(event_data, week_label)
            all_records.extend(records)
            
            print(f"    ✅ {len(records)} prop lines collected")
            
            time.sleep(2)  # Rate limiting
        
        print(f"\n  📊 {week_label} Summary: {len(new_events)} games processed, {len(all_records)} total prop lines")
        
        return all_records
    
    def scrape_full_season_to_csv(self, output_file: str, markets: Optional[List[str]] = None) -> str:
        """Scrape entire 2024 season efficiently - one query per week."""
        if markets is None:
            markets = self.default_markets
        
        print(f"\n{'='*70}")
        print(f"🏈 SCRAPING FULL 2024 NFL SEASON")
        print(f"{'='*70}")
        print(f"Strategy: Use commenceTimeFrom/To filters to capture all games")
        print(f"Markets: {', '.join([self.market_mapping.get(m, m) for m in markets])}")
        print(f"{'='*70}")
        
        week_ranges = self.get_week_date_ranges()
        all_records = []
        total_games = 0
        
        for week_info in week_ranges:
            records = self.scrape_week_range(week_info, markets)
            all_records.extend(records)
            
            if records:
                total_games += len(self.seen_events)
            
            # Check quota after each week
            quota = self.check_quota()
            print(f"\n  💰 Credits remaining: {quota['remaining']}")
            
            if quota['remaining'] < 100:
                print("\n  ⚠️  Less than 100 credits remaining! Stopping...")
                break
            
            time.sleep(1)
        
        # Convert to DataFrame
        df = pd.DataFrame(all_records)
        
        if df.empty:
            print("\n❌ No data collected!")
            return None
        
        # Remove any duplicate rows (extra safety)
        original_count = len(df)
        df = df.drop_duplicates(subset=['event_id', 'player', 'betting_event'])
        duplicate_count = original_count - len(df)
        
        if duplicate_count > 0:
            print(f"\n  ℹ️  Removed {duplicate_count} duplicate rows")
        
        # Save to CSV
        df.to_csv(output_file, index=False)
        
        print(f"\n{'='*70}")
        print(f"✅ SUCCESS!")
        print(f"{'='*70}")
        print(f"Unique games processed: {len(self.seen_events)}")
        print(f"Total prop lines: {len(df)}")
        print(f"Saved to: {output_file}")
        print(f"{'='*70}\n")
        
        # Show summary stats
        print("📊 SUMMARY BY WEEK:")
        week_summary = df['week'].value_counts().sort_index()
        print(week_summary)
        
        print(f"\n📋 COMPLETE GAME LOG:")
        print(f"{'='*70}")
        # Group by week and show all unique games
        for week in df['week'].unique():
            week_games = df[df['week'] == week][['away_team', 'home_team', 'commence_time']].drop_duplicates()
            print(f"\n{week}: {len(week_games)} games")
            for idx, game in week_games.iterrows():
                print(f"  • {game['away_team']} @ {game['home_team']} ({game['commence_time']})")
        
        return output_file


# USAGE - SCRAPE ENTIRE 2024 SEASON EFFICIENTLY
if __name__ == "__main__":
    API_KEY = os.environ["ODDS_API_KEY"]
    
    scraper = NFLPropsToCSV(API_KEY)
    
    # Check starting quota
    quota = scraper.check_quota()
    print(f"\n💰 Starting quota: {quota['remaining']} credits")
    print(f"\n📋 EFFICIENCY NOTES:")
    print(f"  • Using ONE query per week (22 queries total)")
    print(f"  • Then 60 credits per game for prop data")
    print(f"  • Estimated: ~280 games × 60 = ~16,800 credits")
    print(f"  • Automatic duplicate prevention built-in")
    print(f"  • Will catch ALL games (Thu/Sun/Mon/Sat)")
    
    input("\n✅ Press ENTER to start scraping the full 2024 season...")
    
    # Scrape entire 2023 season
    scraper.scrape_full_season_to_csv(
        output_file='nfl_props_2023_FULL_SEASON.csv',
        markets=[
            'player_pass_tds',
            'player_pass_yds',
            'player_rush_yds',
            'player_reception_yds',
            'player_receptions',
            'player_anytime_td'
        ]
    )
    
    # Check final quota
    quota = scraper.check_quota()
    print(f"\n💰 Final quota: {quota['remaining']} credits\n")