import requests
import pandas as pd
from datetime import datetime, timedelta
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from Utilities.week_api import get_nfl_current_week

# Your existing database connection functions
def get_connection():
    """Create a connection to the Supabase database"""
    try:
        DATABASE_URL = "postgresql://postgres.dznwitnvhigmzjagvavn:Football1!@aws-0-us-west-1.pooler.supabase.com:6543/postgres"
        from sqlalchemy import create_engine
        engine = create_engine(DATABASE_URL)
        print('Successfully connected to the database!')
        return engine
    except Exception as error:
        print(f'Error connecting to the database: {error}')
        return None

def execute_query(query):
    """Execute a query and return results as a pandas DataFrame"""
    try:
        engine = get_connection()
        if engine is None:
            return None
        from sqlalchemy import text
        with engine.connect() as conn:
            df = pd.read_sql_query(text(query), conn)
        print("Query executed successfully.")
        return df
    except Exception as error:
        print(f'Error executing query: {error}')
        return None

class NFLOddsAPIUpdater:
    def __init__(self, api_key):
        self.api_key = api_key
        self.base_url = "https://api.the-odds-api.com/v4"
        
        # Team mapping - API full names to your database 3-letter codes
        # Based on your sample showing "CLE" and "MIN"
        self.team_name_to_code = {
            'Kansas City Chiefs': 'KAN',
            'Los Angeles Chargers': 'LAC', 
            'Philadelphia Eagles': 'PHI',
            'Dallas Cowboys': 'DAL',
            'Cleveland Browns': 'CLE',  # Confirmed from your sample
            'Cincinnati Bengals': 'CIN',
            'New England Patriots': 'NWE',
            'Las Vegas Raiders': 'LVR',
            'Washington Commanders': 'WAS',
            'New York Giants': 'NYG',
            'New York Jets': 'NYJ',
            'Pittsburgh Steelers': 'PIT',
            'Indianapolis Colts': 'IND',
            'Miami Dolphins': 'MIA',
            'Jacksonville Jaguars': 'JAX',
            'Carolina Panthers': 'CAR',
            'New Orleans Saints': 'NOR',
            'Arizona Cardinals': 'ARI',
            'Atlanta Falcons': 'ATL',
            'Tampa Bay Buccaneers': 'TAM',
            'Denver Broncos': 'DEN',
            'Tennessee Titans': 'TEN',
            'Seattle Seahawks': 'SEA',
            'San Francisco 49ers': 'SFO',
            'Los Angeles Rams': 'LAR',
            'Houston Texans': 'HOU',
            'Buffalo Bills': 'BUF',
            'Baltimore Ravens': 'BAL',
            'Chicago Bears': 'CHI',
            'Minnesota Vikings': 'MIN',  # Confirmed from your sample
            'Green Bay Packers': 'GNB',
            'Detroit Lions': 'DET'
        }

    def get_nfl_odds_from_api(self):
        """Fetch current NFL odds from The Odds API"""
        url = f"{self.base_url}/sports/americanfootball_nfl/odds/"
        
        params = {
            'apiKey': self.api_key,
            'regions': 'us',
            'markets': 'spreads,totals',
            'bookmakers': 'draftkings',
            'oddsFormat': 'american'
        }
        
        try:
            response = requests.get(url, params=params)
            response.raise_for_status()
            
            # Check API usage
            remaining = response.headers.get('x-requests-remaining')
            used = response.headers.get('x-requests-used') 
            cost = response.headers.get('x-requests-last')
            print(f"API Usage - Remaining: {remaining}, Used: {used}, Cost: {cost}")
            
            return response.json()
            
        except requests.exceptions.RequestException as e:
            print(f"Error fetching odds from API: {e}")
            return []

    def get_database_games_for_week(self, week_number, season="2025"):
        """Fetch games from database for specified week"""
        query = f"""
        SELECT id, season, week, hometeamid, awayteamid, spread, over_under, spreadfavoriteteam,
               date, time
        FROM stats.currentseasonschedule 
        WHERE week = {week_number} AND season = '{season}'
        ORDER BY date, time
        """
        
        print(f"Fetching games from database for Week {week_number}...")
        df = execute_query(query)
        
        if df is not None and not df.empty:
            print(f"Found {len(df)} games in database for Week {week_number}")
            return df
        else:
            print(f"No games found in database for Week {week_number}")
            return pd.DataFrame()

    def parse_api_odds(self, api_data):
        """Parse API odds data into structured format"""
        parsed_games = []
        
        for game in api_data:
            game_info = {
                'api_game_id': game['id'],
                'commence_time': game['commence_time'],
                'home_team_api': game['home_team'],
                'away_team_api': game['away_team'],
                'home_team_code': self.team_name_to_code.get(game['home_team']),
                'away_team_code': self.team_name_to_code.get(game['away_team'])
            }
            
            # Extract DraftKings odds
            for bookmaker in game['bookmakers']:
                if bookmaker['key'] == 'draftkings':
                    for market in bookmaker['markets']:
                        if market['key'] == 'spreads':
                            # Parse spread data
                            for outcome in market['outcomes']:
                                if outcome['name'] == game['home_team']:
                                    game_info['home_spread'] = outcome['point']
                                    game_info['home_spread_price'] = outcome['price']
                                elif outcome['name'] == game['away_team']:
                                    game_info['away_spread'] = outcome['point']
                                    game_info['away_spread_price'] = outcome['price']
                        
                        elif market['key'] == 'totals':
                            # Parse totals data
                            for outcome in market['outcomes']:
                                if outcome['name'] == 'Over':
                                    game_info['total_line'] = outcome['point']
                                    game_info['over_price'] = outcome['price']
                                elif outcome['name'] == 'Under':
                                    game_info['under_price'] = outcome['price']
            
            # Determine favorite and format spread (always negative for favorite)
            if 'home_spread' in game_info and 'away_spread' in game_info:
                home_spread = game_info['home_spread']
                away_spread = game_info['away_spread']
                
                if home_spread < 0:  # Home team favored
                    game_info['favorite_team'] = game_info['home_team_code']
                    game_info['spread'] = home_spread  # Already negative
                elif away_spread < 0:  # Away team favored
                    game_info['favorite_team'] = game_info['away_team_code']
                    game_info['spread'] = away_spread  # Already negative
                else:
                    # Pick'em game
                    game_info['favorite_team'] = None
                    game_info['spread'] = 0
            
            # Only include games where we can map both teams
            if game_info['home_team_code'] and game_info['away_team_code']:
                parsed_games.append(game_info)
            else:
                missing_teams = []
                if not game_info['home_team_code']:
                    missing_teams.append(f"HOME: {game['home_team']}")
                if not game_info['away_team_code']:
                    missing_teams.append(f"AWAY: {game['away_team']}")
                print(f"WARNING: Could not map team names - {', '.join(missing_teams)}")
        
        return parsed_games

    def match_api_to_database_games(self, db_games, api_games):
        """Match API games to database games"""
        matches = []
        unmatched_db = []
        unmatched_api = []
        
        for _, db_game in db_games.iterrows():
            db_home = db_game['hometeamid']
            db_away = db_game['awayteamid']
            
            # Find matching API game
            api_match = None
            for api_game in api_games:
                if (api_game['home_team_code'] == db_home and 
                    api_game['away_team_code'] == db_away):
                    api_match = api_game
                    break
            
            if api_match:
                match_info = {
                    'db_id': db_game['id'],
                    'week': db_game['week'],
                    'season': db_game['season'],
                    'hometeamid': db_home,
                    'awayteamid': db_away,
                    'current_spread': db_game.get('spread'),
                    'current_over_under': db_game.get('over_under'),
                    'current_favorite': db_game.get('spreadfavoriteteam'),
                    'api_spread': api_match.get('spread'),
                    'api_total': api_match.get('total_line'),
                    'api_favorite': api_match.get('favorite_team'),
                    'api_home_team': api_match['home_team_api'],
                    'api_away_team': api_match['away_team_api'],
                    'game_date': db_game['date'],
                    'game_time': db_game['time']
                }
                matches.append(match_info)
            else:
                unmatched_db.append(f"{db_away} @ {db_home}")
        
        # Find API games that didn't match any DB games
        matched_api_ids = [m['api_spread'] for m in matches if 'api_spread' in m]
        for api_game in api_games:
            if api_game.get('spread') not in matched_api_ids:
                unmatched_api.append(f"{api_game['away_team_api']} @ {api_game['home_team_api']}")
        
        # Print matching summary
        print(f"Game Matching Summary:")
        print(f"  Successful matches: {len(matches)}")
        print(f"  Unmatched DB games: {len(unmatched_db)}")
        print(f"  Unmatched API games: {len(unmatched_api)}")
        
        if unmatched_db:
            print(f"  DB games without API match: {unmatched_db}")
        if unmatched_api:
            print(f"  API games without DB match: {unmatched_api}")
        
        return matches

    def update_database_with_api_odds(self, matches):
        """Update database with odds from API"""
        updated_count = 0
        
        for match in matches:
            success = self.update_single_game_odds(
                game_id=match['db_id'],
                spread=match['api_spread'],
                over_under=match['api_total'],
                favorite_team=match['api_favorite']
            )
            
            if success:
                updated_count += 1
                spread_str = f"{match['api_spread']}" if match['api_spread'] is not None else "No line"
                total_str = f"{match['api_total']}" if match['api_total'] is not None else "No total"
                fav_str = match['api_favorite'] if match['api_favorite'] else "Pick'em"
                
                print(f"✅ {match['awayteamid']} @ {match['hometeamid']} - "
                      f"Spread: {spread_str}, O/U: {total_str}, Fav: {fav_str}")
            else:
                print(f"❌ Failed: {match['awayteamid']} @ {match['hometeamid']}")
        
        print(f"\n🏈 Successfully updated {updated_count}/{len(matches)} games")
        return updated_count

    def update_single_game_odds(self, game_id, spread, over_under, favorite_team):
        """Update individual game odds in database using game ID"""
        try:
            engine = get_connection()
            if engine is None:
                return False
            
            from sqlalchemy import text
            
            update_query = text("""
            UPDATE stats.currentseasonschedule 
            SET spread = :spread, 
                over_under = :over_under, 
                spreadfavoriteteam = :favorite_team
            WHERE id = :game_id
            """)
            
            with engine.begin() as conn:
                conn.execute(update_query, {
                    'spread': spread,
                    'over_under': over_under,
                    'favorite_team': favorite_team,
                    'game_id': game_id
                })
                
            return True
            
        except Exception as error:
            print(f'Database update error: {error}')
            return False

    def update_odds_for_week(self, week_number, season="2025"):
        """Main function to update odds for a specific week"""
        print(f"Starting NFL odds update for Week {week_number}")
        
        # 1. Get games from database
        db_games = self.get_database_games_for_week(week_number, season)
        if db_games.empty:
            print("No games found in database to update")
            return 0
        
        # 2. Fetch odds from API
        api_data = self.get_nfl_odds_from_api()
        if not api_data:
            print("No odds data retrieved from API")
            return 0
        
        # 3. Parse API data
        api_games = self.parse_api_odds(api_data)
        if not api_games:
            print("No valid games parsed from API data")
            return 0
        
        print(f"Found {len(api_games)} games from API")
        
        # 4. Match API games to database games
        matches = self.match_api_to_database_games(db_games, api_games)
        if not matches:
            print("No matches found between API and database games")
            return 0
        
        # 5. Update database
        updated_count = self.update_database_with_api_odds(matches)
        
        return updated_count

    def print_odds_summary(self, week_number, season="2025"):
        """Print summary of current odds in database"""
        db_games = self.get_database_games_for_week(week_number, season)
        
        if not db_games.empty:
            print(f"\n=== WEEK {week_number} ODDS SUMMARY ===")
            for _, game in db_games.iterrows():
                spread = f"{game['spread']}" if pd.notna(game['spread']) else 'No line'
                over_under = f"{game['over_under']}" if pd.notna(game['over_under']) else 'No total'
                favorite = game['spreadfavoriteteam'] if pd.notna(game['spreadfavoriteteam']) else 'Pick\'em'
                
                print(f"{game['awayteamid']} @ {game['hometeamid']} ({game['date']}): "
                      f"Spread: {spread}, O/U: {over_under}, Favorite: {favorite}")

    def verify_team_mappings(self):
        """Helper function to verify all team mappings are correct"""
        print("Current team mappings:")
        for api_name, db_code in sorted(self.team_name_to_code.items()):
            print(f"  {api_name} -> {db_code}")
        
        print(f"\nTotal teams mapped: {len(self.team_name_to_code)}")
        
        # Check for any missing standard NFL teams
        expected_teams = 32
        if len(self.team_name_to_code) != expected_teams:
            print(f"WARNING: Expected {expected_teams} teams, but only have {len(self.team_name_to_code)} mapped")


def main():
    """Main execution function"""
    # Your API key
    API_KEY = 'd7fb73044ce1f29dddab4e9a93ab27dd' #"88d83486f5cb462cc407e7a8936c520f" #"803d4bf3f016837c732a0abb2d618d9a"
    
    # Initialize updater
    updater = NFLOddsAPIUpdater(API_KEY)
    
    # Verify team mappings
    print("Verifying team mappings...")
    updater.verify_team_mappings()
    
    # Get current week (or specify a week for testing)
    week = get_nfl_current_week ()
    current_week = week
    # For testing, you could manually set: current_week = 5
    
    # Update odds for current week
    print(f"\nUpdating odds for Week {current_week}")
    updated_count = updater.update_odds_for_week(current_week)
    
    # Print summary
    if updated_count > 0:
        updater.print_odds_summary(current_week)
    
    return updated_count

if __name__ == "__main__":
    main()