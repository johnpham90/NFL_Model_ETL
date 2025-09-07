import requests
from bs4 import BeautifulSoup
import json
import time
import pandas as pd
from datetime import datetime
import re
import psycopg2
from sqlalchemy import create_engine
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from Utilities.current_week_api import get_nfl_current_week


# Import your database utility
def get_connection():
    """Create a connection to the Supabase database"""
    try:
        # Hardcoded database URL
        DATABASE_URL = "postgresql://postgres.dznwitnvhigmzjagvavn:Football1!@aws-0-us-west-1.pooler.supabase.com:6543/postgres"
        
        # Create SQLAlchemy engine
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
        # use a Connection for SQLAlchemy 2.x compatibility
        with engine.connect() as conn:
            df = pd.read_sql_query(text(query), conn)
        print("Query executed successfully.")
        return df
    except Exception as error:
        print(f'Error executing query: {error}')
        return None

def execute_update(query, params=None):
    """Execute an update query"""
    try:
        engine = get_connection()
        if engine is None:
            return False

        from sqlalchemy import text
        # use a transaction context manager (engine.begin) so commits are handled correctly
        with engine.begin() as conn:
            if params:
                conn.execute(text(query), params)
            else:
                conn.execute(text(query))
        print("Update executed successfully.")
        return True
    except Exception as error:
        print(f'Error executing update: {error}')
        return False

class NFLOddsScraper:
    def __init__(self):
        self.base_url = "https://www.cbssports.com/nfl/odds/2025/regular/week-{}"
        self.headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.5',
            'Accept-Encoding': 'gzip, deflate',
            'Connection': 'keep-alive',
            'Upgrade-Insecure-Requests': '1',
        }
        self.session = requests.Session()
        self.session.headers.update(self.headers)
        
        # Team mapping for database format
        self.team_mapping = {
            # Common variations to your DB format
            'KC': 'KAN', 'KANSAS CITY': 'KAN', 'CHIEFS': 'KAN', 'KCCHIEFS': 'KAN',
            'LAC': 'LAC', 'LOS ANGELES CHARGERS': 'LAC', 'CHARGERS': 'LAC', 'LACCHARGERS': 'LAC',
            'PHI': 'PHI', 'PHILADELPHIA': 'PHI', 'EAGLES': 'PHI', 'PHIEAGLES': 'PHI',
            'DAL': 'DAL', 'DALLAS': 'DAL', 'COWBOYS': 'DAL', 'DALCOWBOYS': 'DAL',
            'CLE': 'CLE', 'CLEVELAND': 'CLE', 'BROWNS': 'CLE', 'CLEBROWNS': 'CLE',
            'CIN': 'CIN', 'CINCINNATI': 'CIN', 'BENGALS': 'CIN', 'CINBENGALS': 'CIN',
            'NE': 'NWE', 'NEW ENGLAND': 'NWE', 'PATRIOTS': 'NWE', 'NEPATRIOTS': 'NWE',
            'LV': 'LVR', 'LAS VEGAS': 'LVR', 'RAIDERS': 'LVR', 'LVRAIDERS': 'LVR',
            'WAS': 'WAS', 'WASHINGTON': 'WAS', 'COMMANDERS': 'WAS', 'WASCOMMANDERS': 'WAS',
            'NYG': 'NYG', 'NEW YORK GIANTS': 'NYG', 'GIANTS': 'NYG', 'NYGGIANTS': 'NYG',
            'NYJ': 'NYJ', 'NEW YORK JETS': 'NYJ', 'JETS': 'NYJ', 'NYJJETS': 'NYJ',
            'PIT': 'PIT', 'PITTSBURGH': 'PIT', 'STEELERS': 'PIT', 'PITSTEELERS': 'PIT',
            'IND': 'IND', 'INDIANAPOLIS': 'IND', 'COLTS': 'IND', 'INDCOLTS': 'IND',
            'MIA': 'MIA', 'MIAMI': 'MIA', 'DOLPHINS': 'MIA', 'MIADOLPHINS': 'MIA',
            'JAX': 'JAX', 'JACKSONVILLE': 'JAX', 'JAGUARS': 'JAX', 'JAXJAGUARS': 'JAX',
            'CAR': 'CAR', 'CAROLINA': 'CAR', 'PANTHERS': 'CAR', 'CARPANTHERS': 'CAR',
            'NO': 'NOR', 'NEW ORLEANS': 'NOR', 'SAINTS': 'NOR', 'NOSAINTS': 'NOR',
            'ARI': 'ARI', 'ARIZONA': 'ARI', 'CARDINALS': 'ARI', 'ARICARDINALS': 'ARI',
            'ATL': 'ATL', 'ATLANTA': 'ATL', 'FALCONS': 'ATL', 'ATLFALCONS': 'ATL',
            'TB': 'TAM', 'TAMPA BAY': 'TAM', 'BUCCANEERS': 'TAM', 'TBBUCCANEERS': 'TAM',
            'DEN': 'DEN', 'DENVER': 'DEN', 'BRONCOS': 'DEN', 'DENBRONCOS': 'DEN',
            'TEN': 'TEN', 'TENNESSEE': 'TEN', 'TITANS': 'TEN', 'TENTITANS': 'TEN',
            'SEA': 'SEA', 'SEATTLE': 'SEA', 'SEAHAWKS': 'SEA', 'SEASEAHAWKS': 'SEA',
            'SF': 'SFO', 'SAN FRANCISCO': 'SFO', '49ERS': 'SFO', 'SF49ERS': 'SFO',
            'LAR': 'LAR', 'LOS ANGELES RAMS': 'LAR', 'RAMS': 'LAR', 'LARRAMS': 'LAR',
            'HOU': 'HOU', 'HOUSTON': 'HOU', 'TEXANS': 'HOU', 'HOUTEXANS': 'HOU',
            'BUF': 'BUF', 'BUFFALO': 'BUF', 'BILLS': 'BUF', 'BUFBILLS': 'BUF',
            'BAL': 'BAL', 'BALTIMORE': 'BAL', 'RAVENS': 'BAL', 'BALRAVENS': 'BAL',
            'CHI': 'CHI', 'CHICAGO': 'CHI', 'BEARS': 'CHI', 'CHIBEARS': 'CHI',
            'MIN': 'MIN', 'MINNESOTA': 'MIN', 'VIKINGS': 'MIN', 'MINVIKINGS': 'MIN',
            'GB': 'GNB', 'GREEN BAY': 'GNB', 'PACKERS': 'GNB', 'GBPACKERS': 'GNB',
            'DET': 'DET', 'DETROIT': 'DET', 'LIONS': 'DET', 'DETLIONS': 'DET'
        }

    def get_database_games(self, week_number, season="2025"):
        """Fetch games from database for specified week"""
        query = f"""
        SELECT season, week, hometeamid, awayteamid, spread, over_under, spreadfavoriteteam 
        FROM stats.currentseasonschedule 
        WHERE week = {week_number} AND season = '{season}'
        """
        
        print(f"Fetching games from database for Week {week_number}...")
        df = execute_query(query)
        
        if df is not None and not df.empty:
            print(f"Found {len(df)} games in database for Week {week_number}")
            return df
        else:
            print(f"No games found in database for Week {week_number}")
            return pd.DataFrame()

    def scrape_week_odds(self, week_number):
        """Scrape odds for a specific week and return as list of matchups"""
        url = self.base_url.format(week_number)
        print(f"Scraping odds from CBS Sports...")
        
        try:
            response = self.session.get(url, timeout=10)
            response.raise_for_status()
            
            soup = BeautifulSoup(response.content, 'html.parser')
            odds_data = self.extract_odds_data(soup, week_number)
            
            if odds_data:
                print(f"Successfully scraped odds for {len(odds_data)} games")
                return odds_data
            else:
                print("No odds data found")
                return []
                
        except requests.RequestException as e:
            print(f"Error scraping Week {week_number}: {e}")
            return []

    def extract_odds_data(self, soup, week_number):
        """Extract odds data from HTML and structure it"""
        # Get all table rows
        rows = soup.select('table tr')
        
        # Extract individual team data first
        team_data = []
        for i, row in enumerate(rows):
            team_info = self.extract_team_data(row)
            if team_info:
                team_data.append(team_info)
        
        # Now pair teams into matchups
        matchups = self.pair_teams_into_matchups(team_data, week_number)
        return matchups

    def extract_team_data(self, row):
        """Extract team and odds data from a single row"""
        cells = row.find_all(['td', 'th'])
        if len(cells) < 3:
            return None
        
        cell_texts = [cell.get_text(strip=True) for cell in cells]
        
        # Skip header rows or empty rows
        if not any(cell_texts) or 'Final' in cell_texts[0] or 'pm' in cell_texts[0]:
            return None
        
        # Look for team name in first cell
        team_name = self.normalize_team_name(cell_texts[0])
        if not team_name:
            return None
        
        team_info = {'team': team_name}
        
        # Extract odds from remaining cells
        for text in cell_texts[1:]:
            if not text or text == '0' or text == '—':
                continue
            
            # Extract spread
            spread_match = re.search(r'([+-]\d+\.?\d*)', text)
            if spread_match and 'spread' not in team_info:
                spread_value = float(spread_match.group(1))
                if abs(spread_value) <= 20:  # Reasonable spread range
                    team_info['spread'] = spread_value
            
            # Extract over/under total
            total_match = re.search(r'([ou])(\d+\.?\d*)', text.lower())
            if total_match:
                total_value = float(total_match.group(2))
                if 35 <= total_value <= 70:  # Reasonable total range
                    team_info['total'] = total_value
                    team_info['total_side'] = total_match.group(1).upper()
        
        return team_info if len(team_info) > 1 else None  # Must have more than just team name

    def pair_teams_into_matchups(self, team_data, week_number):
        """Pair individual team rows into game matchups"""
        matchups = []
        i = 0
        
        while i < len(team_data) - 1:
            team1 = team_data[i]
            team2 = team_data[i + 1]
            
            # Check if these two teams form a valid matchup
            if self.are_valid_matchup(team1, team2):
                matchup = self.create_matchup(team1, team2, week_number)
                if matchup:
                    matchups.append(matchup)
                i += 2  # Skip both teams since we used them
            else:
                i += 1  # Move to next team
        
        return matchups

    def are_valid_matchup(self, team1, team2):
        """Check if two teams can form a valid matchup"""
        # Teams should have complementary spreads or both have totals
        if 'spread' in team1 and 'spread' in team2:
            # Spreads should be opposite (one positive, one negative) and similar magnitude
            spread1 = team1['spread']
            spread2 = team2['spread']
            if (spread1 < 0 and spread2 > 0) or (spread1 > 0 and spread2 < 0):
                if abs(abs(spread1) - abs(spread2)) <= 1:  # Similar magnitude
                    return True
        
        # Or both teams have totals
        if 'total' in team1 and 'total' in team2:
            return abs(team1['total'] - team2['total']) <= 1  # Similar totals
        
        return False

    def create_matchup(self, team1, team2, week_number):
        """Create a matchup from two team data objects"""
        # Determine home/away based on spread (favorite is usually home, but not always)
        # For now, we'll use the order they appear and fix home/away later in database matching
        
        matchup = {
            'week': week_number,
            'team1': team1['team'],
            'team2': team2['team'],
        }
        
        # Determine spread and favorite
        if 'spread' in team1 and 'spread' in team2:
            if team1['spread'] < 0:  # team1 is favored
                matchup['spread'] = -abs(team1['spread'])
                matchup['favorite_team'] = team1['team']
            else:  # team2 is favored
                matchup['spread'] = -abs(team2['spread'])
                matchup['favorite_team'] = team2['team']
        
        # Get over/under total
        if 'total' in team1:
            matchup['over_under'] = team1['total']
        elif 'total' in team2:
            matchup['over_under'] = team2['total']
        
        return matchup

    def normalize_team_name(self, team_text):
        """Convert team name to database format"""
        team_upper = team_text.upper().strip()
        
        # Direct mapping
        if team_upper in self.team_mapping:
            return self.team_mapping[team_upper]
        
        # Partial matching for team names
        for key, value in self.team_mapping.items():
            if key in team_upper or team_upper in key:
                return value
        
        return None

    def update_database_odds(self, week_number, season="2025"):
        """Main function to scrape odds and update database"""
        print(f"Starting odds update process for Week {week_number}")
        
        # 1. Get games from database
        db_games = self.get_database_games(week_number, season)
        if db_games.empty:
            print("No games found in database to update")
            return
        
        # 2. Scrape odds data
        scraped_matchups = self.scrape_week_odds(week_number)
        if not scraped_matchups or len(scraped_matchups) == 0:
            print("No odds data scraped")
            return
        
        # Convert to DataFrame for easier processing
        scraped_df = pd.DataFrame(scraped_matchups)
        
        # 3. Match and update games
        updates_made = 0
        for _, db_game in db_games.iterrows():
            home_team = db_game['hometeamid']
            away_team = db_game['awayteamid']
            
            # Find matching scraped game (try both team orders)
            matching_odds = None
            
            # Try direct match
            match1 = scraped_df[
                ((scraped_df['team1'] == away_team) & (scraped_df['team2'] == home_team)) |
                ((scraped_df['team1'] == home_team) & (scraped_df['team2'] == away_team))
            ]
            
            if not match1.empty:
                odds_row = match1.iloc[0]
                
                # Determine which team is home/away in scraped data
                if odds_row['team1'] == away_team and odds_row['team2'] == home_team:
                    # Correct order: team1 = away, team2 = home
                    away_team_scraped = odds_row['team1']
                    home_team_scraped = odds_row['team2']
                else:
                    # Reversed order: team1 = home, team2 = away  
                    away_team_scraped = odds_row['team2']
                    home_team_scraped = odds_row['team1']
                
                # Update database record
                spread = odds_row.get('spread')
                over_under = odds_row.get('over_under')
                favorite = odds_row.get('favorite_team')
                
                update_success = self.update_game_odds(
                    week_number, season, home_team, away_team,
                    spread, over_under, favorite
                )
                
                if update_success:
                    updates_made += 1
                    print(f"✅ {away_team} @ {home_team}")
                else:
                    print(f"❌ Failed to update {away_team} @ {home_team}")
            else:
                print(f"⚠️  No odds found for {away_team} @ {home_team}")
        
        print(f"🏈 Update complete: {updates_made}/{len(db_games)} games updated")

    def update_game_odds(self, week, season, home_team, away_team, spread, over_under, favorite_team):
        """Update individual game odds in database"""
        try:
            engine = get_connection()
            if engine is None:
                return False
            
            # Use text() for raw SQL with SQLAlchemy 2.0+
            from sqlalchemy import text
            
            update_query = text("""
            UPDATE stats.currentseasonschedule 
            SET spread = :spread, over_under = :over_under, spreadfavoriteteam = :favorite_team
            WHERE week = :week AND season = :season AND hometeamid = :home_team AND awayteamid = :away_team
            """)
            
            with engine.connect() as conn:
                result = conn.execute(update_query, {
                    'spread': spread,
                    'over_under': over_under, 
                    'favorite_team': favorite_team,
                    'week': week,
                    'season': season,
                    'home_team': home_team,
                    'away_team': away_team
                })
                conn.commit()
                
            return True
            
        except Exception as error:
            print(f'Database update error: {error}')
            return False

    def print_update_summary(self, week_number):
        """Print summary of updated odds"""
        db_games = self.get_database_games(week_number)
        if not db_games.empty:
            print(f"\n=== WEEK {week_number} ODDS SUMMARY ===")
            for _, game in db_games.iterrows():
                spread = f"{game['spread']}" if pd.notna(game['spread']) else 'No line'
                over_under = f"{game['over_under']}" if pd.notna(game['over_under']) else 'No total'
                favorite = game['spreadfavoriteteam'] if pd.notna(game['spreadfavoriteteam']) else 'No favorite'
                
                print(f"{game['awayteamid']} @ {game['hometeamid']}: "
                      f"Spread: {spread}, O/U: {over_under}, Favorite: {favorite}")


# Main execution function
def main():
    """Main function to run the odds scraper"""
    scraper = NFLOddsScraper()
    
    # Update odds for specified week
    current_week = get_nfl_current_week()
    week_to_update = current_week
    
    print(f"Starting NFL odds update for Week {week_to_update}")
    scraper.update_database_odds(week_to_update)
    
    # Print summary of current odds
    scraper.print_update_summary(week_to_update)

if __name__ == "__main__":
    main()