import requests
import pandas as pd
import time
from datetime import datetime, timedelta
from typing import List, Dict, Any, Optional
import json
import psycopg2
from psycopg2.extras import execute_values

class NFLPropsScraper:
    """
    Scrapes historical NFL player props from The Odds API (DraftKings only)
    and writes directly to PostgreSQL database (stats.playerpropline table).
    """
    
    def __init__(self, api_key: str, db_connection_string: str):
        self.api_key = api_key
        self.db_connection_string = db_connection_string
        self.base_url = "https://api.the-odds-api.com/v4"
        self.sport = "americanfootball_nfl"
        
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
        
        # Team name to team ID mapping
        self.team_mapping = {
            'Arizona Cardinals': 'ARI',
            'Atlanta Falcons': 'ATL',
            'Baltimore Ravens': 'BAL',
            'Buffalo Bills': 'BUF',
            'Carolina Panthers': 'CAR',
            'Chicago Bears': 'CHI',
            'Cincinnati Bengals': 'CIN',
            'Cleveland Browns': 'CLE',
            'Dallas Cowboys': 'DAL',
            'Denver Broncos': 'DEN',
            'Detroit Lions': 'DET',
            'Houston Texans': 'HOU',
            'Jacksonville Jaguars': 'JAX',
            'Los Angeles Rams': 'LAR',
            'Miami Dolphins': 'MIA',
            'Minnesota Vikings': 'MIN',
            'New York Giants': 'NYG',
            'New York Jets': 'NYJ',
            'Philadelphia Eagles': 'PHI',
            'Pittsburgh Steelers': 'PIT',
            'Seattle Seahawks': 'SEA',
            'Tennessee Titans': 'TEN',
            'Indianapolis Colts': 'IND',
            'Green Bay Packers': 'GNB',
            'Tampa Bay Buccaneers': 'TAM',
            'New England Patriots': 'NWE',
            'Kansas City Chiefs': 'KAN',
            'New Orleans Saints': 'NOR',
            'San Francisco 49ers': 'SFO',
            'Las Vegas Raiders': 'LVR',
            'Washington Commanders': 'WAS',
            'Los Angeles Chargers': 'LAC'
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
        
    def get_team_id(self, team_name: str) -> str:
        """Convert full team name to team ID."""
        return self.team_mapping.get(team_name, 'UNK')
    
    def generate_game_summary_id(self, season: int, week: int, away_team_id: str, home_team_id: str) -> str:
        """Generate gamesummaryid in format: gs-YYYYWWAWAYTEAMHOMETEAM"""
        return f"gs-{season}{week:02d}{away_team_id}{home_team_id}"
    
    def format_date(self, iso_date: str) -> str:
        """Convert ISO date to format: Sep 12, 2004"""
        try:
            dt = datetime.fromisoformat(iso_date.replace('Z', '+00:00'))
            formatted = dt.strftime('%b %d, %Y')
            parts = formatted.split()
            if len(parts) == 3:
                day_with_comma = parts[1]
                day = day_with_comma.rstrip(',')
                day_no_zero = day.lstrip('0') or '0'
                parts[1] = day_no_zero + ','
                formatted = ' '.join(parts)
            return formatted
        except Exception as e:
            print(f"Error formatting date {iso_date}: {e}")
            return None
    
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
    
    def get_historical_events(self, date: str) -> List[Dict[str, Any]]:
        """Get all NFL events for a specific date."""
        url = f"{self.base_url}/historical/sports/{self.sport}/events"
        params = {'apiKey': self.api_key, 'date': date}
        
        try:
            response = requests.get(url, params=params)
            response.raise_for_status()
            data = response.json()
            
            print(f"Found {len(data.get('data', []))} events for {date}")
            return data.get('data', [])
            
        except Exception as e:
            print(f"Error getting events for {date}: {e}")
            return []
    
    def get_event_props(self, event_id: str, date: str, markets: List[str]) -> Dict[str, Any]:
        """Get player props for a specific event with error handling."""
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
                    print(f"  ⚠️  Rate limited. Waiting {wait_time}s...")
                    time.sleep(wait_time)
                    continue
                
                response.raise_for_status()
                
                last_cost = int(response.headers.get('x-requests-last', 0))
                remaining = int(response.headers.get('x-requests-remaining', 0))
                print(f"  Cost: {last_cost} credits | Remaining: {remaining}")
                
                return response.json()
                
            except requests.exceptions.Timeout:
                print(f"  ⚠️  Timeout on attempt {attempt + 1}/{max_retries}")
                if attempt < max_retries - 1:
                    time.sleep(2)
            except requests.exceptions.RequestException as e:
                print(f"  ❌ Request error: {e}")
                if attempt < max_retries - 1:
                    time.sleep(2)
            except Exception as e:
                print(f"  ❌ Unexpected error: {e}")
                break
        
        print(f"  ❌ Failed after {max_retries} attempts")
        return {}
    
    def filter_events_by_week(self, events: List[Dict], query_date: str) -> List[Dict]:
        """No filtering - return all events. Duplicate prevention in database handles overlaps."""
        return events
    
    def parse_props_to_schema(self, event_data: Dict[str, Any], season: int) -> List[Dict[str, Any]]:
        """Parse API response into your table schema format."""
        records = []
        
        if 'data' not in event_data:
            return records
        
        game = event_data['data']
        
        event_id = game.get('id', '')
        home_team = game.get('home_team', '')
        away_team = game.get('away_team', '')
        commence_time = game.get('commence_time', '')
        home_team_id = self.get_team_id(home_team)
        away_team_id = self.get_team_id(away_team)
        game_summary_id = self.generate_game_summary_id(season, 0, away_team_id, home_team_id)
        game_date = self.format_date(commence_time)
        
        for bookmaker in game.get('bookmakers', []):
            if bookmaker['key'] != 'draftkings':
                continue
            
            for market in bookmaker.get('markets', []):
                market_key = market['key']
                betting_event = self.market_mapping.get(market_key, market_key)
                
                player_data = {}
                for outcome in market.get('outcomes', []):
                    player_name = outcome.get('description', outcome.get('name', ''))
                    
                    if player_name not in player_data:
                        player_data[player_name] = {
                            'player': player_name,
                            'prop_line': outcome.get('point'),
                            'over_odds': None,
                            'under_odds': None
                        }
                    
                    outcome_name = outcome.get('name', '').lower()
                    if outcome_name == 'over':
                        player_data[player_name]['over_odds'] = outcome.get('price')
                    elif outcome_name == 'under':
                        player_data[player_name]['under_odds'] = outcome.get('price')
                    elif outcome_name == 'yes':
                        player_data[player_name]['over_odds'] = outcome.get('price')
                        player_data[player_name]['prop_line'] = 0.5
                
                for player_name, data in player_data.items():
                    record = {
                        'event_id': event_id,
                        'gamesummaryid': game_summary_id,
                        'season': season,
                        'week': None,
                        'date': game_date,
                        'hometeamid': home_team_id,
                        'awayteamid': away_team_id,
                        'player': data['player'],
                        'betting_event': betting_event,
                        'teamid': None,
                        'pos': None,
                        'prop_line': data['prop_line'],
                        'over_odds': data['over_odds'],
                        'under_odds': data['under_odds'],
                        'stats_results': None,
                        'margin': None,
                        'results': None,
                        'playerid': None
                    }
                    records.append(record)
        
        return records
    
    def scrape_date(self, season: int, query_date: str, markets: Optional[List[str]] = None) -> pd.DataFrame:
        """Scrape all props for games on a specific date."""
        if markets is None:
            markets = self.default_markets
        
        print(f"\n{'='*60}")
        print(f"Scraping {season} Season - {query_date}")
        print(f"Markets: {', '.join([self.market_mapping.get(m, m) for m in markets])}")
        print(f"{'='*60}\n")
        
        events = self.get_historical_events(query_date)
        
        if not events:
            print("No events found!")
            return pd.DataFrame()
        
        events = self.filter_events_by_week(events, query_date)
        print(f"Processing: {len(events)} games\n")
        
        if not events:
            return pd.DataFrame()
        
        all_records = []
        
        for i, event in enumerate(events, 1):
            event_id = event['id']
            home_team = event['home_team']
            away_team = event['away_team']
            
            print(f"[{i}/{len(events)}] {away_team} @ {home_team}")
            
            event_data = self.get_event_props(event_id, query_date, markets)
            
            if not event_data or 'data' not in event_data:
                print(f"  ⚠️  No data, skipping...")
                continue
            
            records = self.parse_props_to_schema(event_data, season)
            all_records.extend(records)
            
            print(f"  Collected {len(records)} records")
            
            time.sleep(2)
        
        df = pd.DataFrame(all_records)
        
        print(f"\n{'='*60}")
        print(f"COMPLETE: {len(df)} total records")
        print(f"{'='*60}\n")
        
        return df
    
    def save_to_database(self, records: List[Dict[str, Any]]) -> int:
        """Save records to PostgreSQL with duplicate prevention."""
        if not records:
            return 0
        
        conn = None
        try:
            conn = psycopg2.connect(self.db_connection_string)
            cursor = conn.cursor()
            
            insert_query = """
                INSERT INTO stats.playerpropline (
                    event_id, gamesummaryid, season, week, date, hometeamid, awayteamid,
                    player, betting_event, teamid, pos, prop_line,
                    over_odds, under_odds, stats_results, margin, results, playerid
                ) VALUES %s
                ON CONFLICT (event_id, player, betting_event) DO NOTHING
            """
            
            values = [
                (r['event_id'], r['gamesummaryid'], r['season'], r['week'], r['date'],
                 r['hometeamid'], r['awayteamid'], r['player'], r['betting_event'],
                 r['teamid'], r['pos'], r['prop_line'], r['over_odds'], r['under_odds'],
                 r['stats_results'], r['margin'], r['results'], r['playerid'])
                for r in records
            ]
            
            execute_values(cursor, insert_query, values)
            conn.commit()
            
            inserted_count = cursor.rowcount
            print(f"✅ Inserted {inserted_count} records\n")
            
            cursor.close()
            return inserted_count
            
        except Exception as e:
            if conn:
                conn.rollback()
            print(f"❌ Database error: {e}")
            return 0
        finally:
            if conn:
                conn.close()
    
    def scrape_and_save_date(self, season: int, query_date: str, markets: Optional[List[str]] = None) -> int:
        """Scrape props and save to database."""
        df = self.scrape_date(season, query_date, markets)
        
        if df.empty:
            return 0
        
        records = df.to_dict('records')
        return self.save_to_database(records)
    
    def get_2024_season_dates(self) -> Dict[str, str]:
        """Get query dates for 2024 season - every Sunday at 11am ET."""
        return {
            'sept8': '2024-09-08T15:00:00Z',
            'sept15': '2024-09-15T15:00:00Z',
            'sept22': '2024-09-22T15:00:00Z',
            'sept29': '2024-09-29T15:00:00Z',
            'oct6': '2024-10-06T15:00:00Z',
            'oct13': '2024-10-13T15:00:00Z',
            'oct20': '2024-10-20T15:00:00Z',
            'oct27': '2024-10-27T15:00:00Z',
            'nov3': '2024-11-03T15:00:00Z',
            'nov10': '2024-11-10T16:00:00Z',
            'nov17': '2024-11-17T16:00:00Z',
            'nov24': '2024-11-24T16:00:00Z',
            'dec1': '2024-12-01T16:00:00Z',
            'dec8': '2024-12-08T16:00:00Z',
            'dec15': '2024-12-15T16:00:00Z',
            'dec22': '2024-12-22T16:00:00Z',
            'dec29': '2024-12-29T16:00:00Z',
            'jan5': '2025-01-05T16:00:00Z',
            'jan11': '2025-01-11T16:00:00Z',
            'jan18': '2025-01-18T16:00:00Z',
            'jan26': '2025-01-26T16:00:00Z',
            'feb9': '2025-02-09T22:00:00Z',
        }
    
    def scrape_season(self, season: int, markets: Optional[List[str]] = None) -> int:
        """Scrape full season and save to database."""
        print(f"\n{'='*60}")
        print(f"🏈 SCRAPING FULL {season} NFL SEASON")
        print(f"{'='*60}\n")
        
        season_dates = self.get_2024_season_dates()
        total_inserted = 0
        
        for label, query_date in season_dates.items():
            print(f"\n📅 {label.upper()}")
            inserted = self.scrape_and_save_date(season, query_date, markets)
            total_inserted += inserted
            
            quota = self.check_quota()
            print(f"💰 Remaining: {quota['remaining']} credits")
            
            if quota['remaining'] < 100:
                print("⚠️  Less than 100 credits remaining!")
                break
            
            time.sleep(2)
        
        print(f"\n{'='*60}")
        print(f"✅ SEASON COMPLETE!")
        print(f"Total inserted: {total_inserted} records")
        print(f"{'='*60}\n")
        
        return total_inserted


# Test script
if __name__ == "__main__":
    # YOUR DETAILS HERE
    DB_CONNECTION = "postgresql://postgres.dznwitnvhigmzjagvavn:Football1!@aws-0-us-west-1.pooler.supabase.com:6543/postgres"
    API_KEY = "88d83486f5cb462cc407e7a8936c520f"
    
    scraper = NFLPropsScraper(API_KEY, DB_CONNECTION)
    
    # Check quota
    quota = scraper.check_quota()
    print(f"\n💰 Starting quota: {quota['remaining']} credits\n")
    
    # TEST: One date (Oct 6, 2024)
    inserted = scraper.scrape_and_save_date(
        season=2024,
        query_date='2024-10-06T15:00:00Z',
        markets=[
            'player_pass_tds',
            'player_pass_yds',
            'player_rush_yds',
            'player_reception_yds',
            'player_receptions',
            'player_anytime_td'
        ]
    )
    
    print(f"\n🎉 TEST COMPLETE: {inserted} records inserted")
    
    # Final quota
    quota = scraper.check_quota()
    print(f"💰 Final quota: {quota['remaining']} credits\n")