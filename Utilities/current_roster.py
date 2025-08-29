import os
import requests
import pandas as pd
from bs4 import BeautifulSoup
import time
import psycopg2
from psycopg2.extras import execute_values
from typing import List, Dict

class PFRSeleniumRosterScraper:
    def __init__(self):
        self.team_mapping = {
            'crd': 'ARI', 'atl': 'ATL', 'rav': 'BAL', 'buf': 'BUF', 'car': 'CAR', 
            'chi': 'CHI', 'cin': 'CIN', 'cle': 'CLE', 'dal': 'DAL', 'den': 'DEN', 
            'det': 'DET', 'gnb': 'GNB', 'htx': 'HOU', 'clt': 'IND', 'jax': 'JAX', 
            'kan': 'KAN', 'rai': 'LVR', 'sdg': 'LAC', 'ram': 'LAR', 'mia': 'MIA', 
            'min': 'MIN', 'nwe': 'NWE', 'nor': 'NOR', 'nyg': 'NYG', 'nyj': 'NYJ', 
            'phi': 'PHI', 'pit': 'PIT', 'sfo': 'SFO', 'sea': 'SEA', 'tam': 'TAM', 
            'oti': 'TEN', 'was': 'WAS'
        }
        
        # Database connection parameters
        self.DB_PARAMS = {
            "host": "db.dznwitnvhigmzjagvavn.supabase.co",
            "database": "postgres",
            "user": "postgres",
            "password": "Football1!",
            "port": 5432
        }

    def connect_to_database(self):
        """Establish connection to PostgreSQL database"""
        try:
            conn = psycopg2.connect(**self.DB_PARAMS)
            print("Successfully connected to database")
            return conn
        except Exception as e:
            print(f"Error connecting to database: {e}")
            return None

    def scrape_team_roster(self, team_pfr_id: str) -> List[Dict]:
        """Use Selenium to scrape 2025 roster page directly"""
        try:
            from selenium import webdriver
            from selenium.webdriver.chrome.options import Options
            from selenium.webdriver.common.by import By
            from selenium.webdriver.support.ui import WebDriverWait
            from selenium.webdriver.support import expected_conditions as EC
            from selenium.webdriver.chrome.service import Service
        except ImportError:
            print("ERROR: Selenium not installed.")
            print("Install with: pip install selenium")
            print("Also download ChromeDriver from: https://chromedriver.chromium.org/")
            return []

        team_shortcode = self.team_mapping.get(team_pfr_id, team_pfr_id.upper())
        url = f"https://www.pro-football-reference.com/teams/{team_pfr_id}/2025_roster.htm"

        # Chrome options to avoid detection
        chrome_options = Options()
        chrome_options.add_argument("--headless")  # Remove this line to see the browser
        chrome_options.add_argument("--no-sandbox")
        chrome_options.add_argument("--disable-dev-shm-usage")
        chrome_options.add_argument("--disable-blink-features=AutomationControlled")
        chrome_options.add_argument("--disable-extensions")
        chrome_options.add_argument("--disable-plugins")
        chrome_options.add_experimental_option("excludeSwitches", ["enable-automation"])
        chrome_options.add_experimental_option('useAutomationExtension', False)
        chrome_options.add_argument("--user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")

        driver = None
        try:
            print(f"Scraping {team_shortcode} roster with Selenium...")
            
            # Try to create driver with automatic ChromeDriver management
            try:
                from webdriver_manager.chrome import ChromeDriverManager
                service = Service(ChromeDriverManager().install())
                driver = webdriver.Chrome(service=service, options=chrome_options)
            except ImportError:
                print("webdriver-manager not installed. Install with: pip install webdriver-manager")
                return []
            except Exception as e:
                print(f"ChromeDriver error: {e}")
                return []
            
            # Avoid detection
            driver.execute_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined})")
            
            # Navigate to page
            driver.get(url)
            print(f"Loaded page: {url}")
            
            # Wait for roster table to load
            wait = WebDriverWait(driver, 20)
            try:
                table = wait.until(EC.presence_of_element_located((By.ID, "roster")))
                print("Roster table found!")
            except:
                print("Roster table not found - page may have loaded differently")
                print(f"Page title: {driver.title}")
                return []
            
            # Get page source and parse with BeautifulSoup
            html = driver.page_source
            soup = BeautifulSoup(html, 'html.parser')
            
            # Extract players
            players = self._extract_players_from_roster(soup, team_shortcode, team_pfr_id)
            
            if players:
                print(f"Successfully extracted {len(players)} players")
                return players
            else:
                print("No players found in roster table")
                return []
            
        except Exception as e:
            print(f"Selenium error for {team_shortcode}: {e}")
            return []
        finally:
            if driver:
                driver.quit()

    def _extract_players_from_roster(self, soup, team_shortcode: str, team_pfr_id: str) -> List[Dict]:
        """Extract players from roster table"""
        players = []
        roster_table = soup.find('table', {'id': 'roster'})
        
        if not roster_table:
            print("No roster table found in HTML")
            return []
        
        tbody = roster_table.find('tbody')
        if not tbody:
            print("No tbody found in roster table")
            return []
        
        rows = tbody.find_all('tr')
        print(f"Found {len(rows)} rows in roster table")
        
        for row in rows:
            # Skip header rows
            if row.get('class') and 'thead' in row.get('class'):
                continue
            
            # Find player cell
            name_cell = row.find('td', {'data-stat': 'player'})
            if not name_cell:
                continue
            
            # Extract player name and ID
            player_link = name_cell.find('a')
            if player_link:
                player_name = player_link.get_text(strip=True)
                player_href = player_link.get('href', '')
                
                # Extract player ID from href
                player_id = ''
                if player_href:
                    parts = player_href.split('/')
                    if len(parts) >= 3:
                        player_id = parts[-1].replace('.htm', '')
            else:
                # No link - just get text
                player_name = name_cell.get_text(strip=True)
                player_id = ''
            
            # Extract status
            status = ''
            status_element = name_cell.find('small')
            if status_element:
                status = status_element.get_text(strip=True).replace('(', '').replace(')', '')
            
            # Extract additional stats from other columns
            position = ''
            games_played = None
            games_started = None
            years = ''
            av_value = None
            
            # Find position column
            pos_cell = row.find('td', {'data-stat': 'pos'})
            if pos_cell:
                position = pos_cell.get_text(strip=True)
            
            # Find games played column
            g_cell = row.find('td', {'data-stat': 'g'})
            if g_cell:
                g_text = g_cell.get_text(strip=True)
                try:
                    games_played = int(g_text) if g_text.isdigit() else None
                except:
                    games_played = None
            
            # Find games started column
            gs_cell = row.find('td', {'data-stat': 'gs'})
            if gs_cell:
                gs_text = gs_cell.get_text(strip=True)
                try:
                    games_started = int(gs_text) if gs_text.isdigit() else None
                except:
                    games_started = None
            
            # Find years/experience column
            yrs_cell = row.find('td', {'data-stat': 'experience'})
            if yrs_cell:
                years = yrs_cell.get_text(strip=True)
            
            # Find AV (Approximate Value) column
            av_cell = row.find('td', {'data-stat': 'av'})
            if av_cell:
                av_text = av_cell.get_text(strip=True)
                if av_text:
                    # Extract numeric part from values like "15a" -> "15"
                    import re
                    numeric_match = re.search(r'\d+', av_text)
                    if numeric_match:
                        try:
                            av_value = int(numeric_match.group())
                        except:
                            av_value = None
                    else:
                        av_value = None
                else:
                    av_value = None
            else:
                av_value = None
            
            # Only add if we have name and player ID
            if player_name and player_id:
                players.append({
                    'playername': player_name,
                    'playerid': player_id,
                    'teamid': team_shortcode,
                    'status': status,
                    'position': position,
                    'games_played': games_played,
                    'games_started': games_started,
                    'years': years,
                    'av': av_value
                })
                print(f"  Found: {player_name} ({player_id}) - Pos: {position}, Years: {years}, AV: {av_value}")
        
        return players

    def clear_existing_roster_data(self, conn):
        """Clear existing data from the roster table"""
        try:
            cursor = conn.cursor()
            cursor.execute("DELETE FROM stats.currentseasonroster")
            conn.commit()
            print("Cleared existing roster data")
            cursor.close()
        except Exception as e:
            print(f"Error clearing existing data: {e}")
    
    def insert_roster_data_to_db(self, df: pd.DataFrame):
        """Insert roster data into PostgreSQL database"""
        if df.empty:
            print("No data to insert into database")
            return False
        
        conn = self.connect_to_database()
        if not conn:
            return False
        
        try:
            # Clear existing data first
            self.clear_existing_roster_data(conn)
            
            cursor = conn.cursor()
            
            # Prepare data for insertion
            data_tuples = []
            for _, row in df.iterrows():
                data_tuples.append((
                    row['playername'],
                    row['playerid'], 
                    row['teamid'],
                    row['status'] if pd.notna(row['status']) and row['status'] != '' else None,
                    row['position'] if pd.notna(row['position']) and row['position'] != '' else None,
                    row['games_played'] if pd.notna(row['games_played']) else None,
                    row['games_started'] if pd.notna(row['games_started']) else None,
                    row['years'] if pd.notna(row['years']) and row['years'] != '' else None,
                    row['av'] if pd.notna(row['av']) else None
                ))
            
            # Insert data using execute_values for better performance
            insert_query = """
            INSERT INTO stats.currentseasonroster (playername, playerid, teamid, status, position, games_played, games_started, years, av)
            VALUES %s
            """
            
            execute_values(cursor, insert_query, data_tuples, page_size=1000)
            conn.commit()
            
            print(f"Successfully inserted {len(data_tuples)} players into database")
            
            cursor.close()
            conn.close()
            return True
            
        except Exception as e:
            print(f"Error inserting data into database: {e}")
            if conn:
                conn.rollback()
                conn.close()
            return False

    def smart_upsert_roster_data_to_db(self, df: pd.DataFrame):
        """Smart upsert - checks if team has existing data and chooses appropriate method"""
        if df.empty:
            print("No data to upsert into database")
            return False
        
        conn = self.connect_to_database()
        if not conn:
            return False
        
        try:
            cursor = conn.cursor()
            
            # Check which teams in this batch already have data
            teams_in_batch = df['teamid'].unique()
            existing_teams = []
            new_teams = []
            
            for team in teams_in_batch:
                cursor.execute(
                    "SELECT COUNT(*) FROM stats.currentseasonroster WHERE teamid = %s",
                    (team,)
                )
                count = cursor.fetchone()[0]
                if count > 0:
                    existing_teams.append(team)
                else:
                    new_teams.append(team)
            
            if new_teams:
                print(f"New teams detected (will INSERT): {new_teams}")
            if existing_teams:
                print(f"Existing teams detected (will UPSERT): {existing_teams}")
            
            # Handle new teams with regular INSERT
            if new_teams:
                new_team_data = df[df['teamid'].isin(new_teams)]
                data_tuples = []
                for _, row in new_team_data.iterrows():
                    data_tuples.append((
                        row['playername'],
                        row['playerid'], 
                        row['teamid'],
                        row['status'] if pd.notna(row['status']) and row['status'] != '' else None,
                        row['position'] if pd.notna(row['position']) and row['position'] != '' else None,
                        row['games_played'] if pd.notna(row['games_played']) else None,
                        row['games_started'] if pd.notna(row['games_started']) else None,
                        row['years'] if pd.notna(row['years']) and row['years'] != '' else None,
                        row['av'] if pd.notna(row['av']) else None
                    ))
                
                insert_query = """
                INSERT INTO stats.currentseasonroster (playername, playerid, teamid, status, position, games_played, games_started, years, av)
                VALUES %s
                """
                
                execute_values(cursor, insert_query, data_tuples, page_size=1000)
                print(f"Inserted {len(data_tuples)} players for new teams")
            
            # Handle existing teams with UPSERT
            if existing_teams:
                existing_team_data = df[df['teamid'].isin(existing_teams)]
                data_tuples = []
                for _, row in existing_team_data.iterrows():
                    data_tuples.append((
                        row['playername'],
                        row['playerid'], 
                        row['teamid'],
                        row['status'] if pd.notna(row['status']) and row['status'] != '' else None,
                        row['position'] if pd.notna(row['position']) and row['position'] != '' else None,
                        row['games_played'] if pd.notna(row['games_played']) else None,
                        row['games_started'] if pd.notna(row['games_started']) else None,
                        row['years'] if pd.notna(row['years']) and row['years'] != '' else None,
                        row['av'] if pd.notna(row['av']) else None
                    ))
                
                upsert_query = """
                INSERT INTO stats.currentseasonroster (playername, playerid, teamid, status, position, games_played, games_started, years, av)
                VALUES %s
                ON CONFLICT (playerid) 
                DO UPDATE SET 
                    playername = EXCLUDED.playername,
                    teamid = EXCLUDED.teamid,
                    status = EXCLUDED.status,
                    position = EXCLUDED.position,
                    games_played = EXCLUDED.games_played,
                    games_started = EXCLUDED.games_started,
                    years = EXCLUDED.years,
                    av = EXCLUDED.av,
                    updated_at = CURRENT_TIMESTAMP
                """
                
                execute_values(cursor, upsert_query, data_tuples, page_size=1000)
                print(f"Upserted {len(data_tuples)} players for existing teams")
            
            conn.commit()
            print(f"Successfully processed {len(df)} total players")
            
            cursor.close()
            conn.close()
            return True
            
        except Exception as e:
            print(f"Error in smart upsert: {e}")
            if conn:
                conn.rollback()
                conn.close()
            return False
    
    def scrape_all_teams_initial_load(self, delay: float = 5.0) -> bool:
        """Initial load - scrape all teams and do full replace"""
        all_players = []
        team_ids = list(self.team_mapping.keys())
        
        print(f"Starting INITIAL LOAD of {len(team_ids)} NFL teams...")
        
        for i, (team_pfr_id, team_shortcode) in enumerate(self.team_mapping.items()):
            players = self.scrape_team_roster(team_pfr_id)
            all_players.extend(players)
            
            print(f"Initial Load Progress: {i+1}/{len(team_ids)} teams completed")
            
            if i < len(team_ids) - 1:
                print(f"Waiting {delay} seconds before next team...")
                time.sleep(delay)
        
        if all_players:
            df = pd.DataFrame(all_players)
            
            print(f"\nInitial Load: {len(df)} total players scraped")
            print(f"Teams represented: {df['teamid'].nunique()}")
            
            # Full replace for initial load
            success = self.insert_roster_data_to_db(df)
            if success:
                print("✓ INITIAL LOAD completed successfully!")
                return True
            else:
                print("✗ Initial load failed")
                return False
        else:
            print("No players were scraped")
            return False

    def scrape_weekly_roster_updates(self, teams_to_update: List[str] = None, delay: float = 5.0) -> bool:
        """Weekly update - scrape specific teams or all teams and upsert changes"""
        
        if teams_to_update is None:
            teams_to_update = list(self.team_mapping.keys())
            print(f"Starting WEEKLY UPDATE for all {len(teams_to_update)} NFL teams...")
        else:
            print(f"Starting WEEKLY UPDATE for {len(teams_to_update)} specified teams...")
        
        all_players = []
        
        for i, team_pfr_id in enumerate(teams_to_update):
            if team_pfr_id not in self.team_mapping:
                print(f"Unknown team ID: {team_pfr_id}, skipping...")
                continue
                
            players = self.scrape_team_roster(team_pfr_id)
            all_players.extend(players)
            
            team_name = self.team_mapping[team_pfr_id]
            print(f"Weekly Update Progress: {i+1}/{len(teams_to_update)} teams completed ({team_name})")
            
            if i < len(teams_to_update) - 1:
                print(f"Waiting {delay} seconds before next team...")
                time.sleep(delay)
        
        if all_players:
            df = pd.DataFrame(all_players)
            
            print(f"\nWeekly Update: {len(df)} players scraped")
            print(f"Teams updated: {df['teamid'].nunique()}")
            
            # Use smart upsert instead of regular upsert
            success = self.smart_upsert_roster_data_to_db(df)
            if success:
                print("✓ WEEKLY UPDATE completed successfully!")
                return True
            else:
                print("✗ Weekly update failed")
                return False
        else:
            print("No players were scraped for weekly update")
            return False
    
    def add_updated_at_column_if_missing(self):
        """Add updated_at column to table if it doesn't exist"""
        conn = self.connect_to_database()
        if not conn:
            return False
        
        try:
            cursor = conn.cursor()
            
            # Check if updated_at column exists
            cursor.execute("""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_schema = 'stats' 
                AND table_name = 'currentseasonroster' 
                AND column_name = 'updated_at'
            """)
            
            if not cursor.fetchone():
                # Add updated_at column
                cursor.execute("""
                    ALTER TABLE stats.currentseasonroster 
                    ADD COLUMN updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                """)
                
                # Add primary key constraint on playerid if it doesn't exist
                try:
                    cursor.execute("""
                        ALTER TABLE stats.currentseasonroster 
                        ADD CONSTRAINT uk_playerid UNIQUE (playerid)
                    """)
                    print("Added unique constraint on playerid")
                except Exception as pk_error:
                    print(f"Note: Could not add unique constraint (may already exist): {pk_error}")
                
                conn.commit()
                print("Added updated_at column")
            else:
                print("Database schema already up to date")
            
            cursor.close()
            conn.close()
            return True
            
        except Exception as e:
            print(f"Error updating database schema: {e}")
            if conn:
                conn.rollback()
                conn.close()
            return False

# Usage
if __name__ == "__main__":
    scraper = PFRSeleniumRosterScraper()
    
    # OPTION 1: Initial Load (run once at start of season)
    print("=== Choose Your Operation ===")
    print("1. INITIAL LOAD - Clear database and load all teams (start of season)")
    print("2. WEEKLY UPDATE - Upsert changes for all teams (weekly maintenance)")
    print("3. SELECTIVE UPDATE - Update specific teams only")
    
    choice = input("Enter your choice (1, 2, or 3): ").strip()
    
    if choice == "1":
        print("\n=== INITIAL LOAD - All Teams ===")
        # Ensure database schema is ready
        scraper.add_updated_at_column_if_missing()
        success = scraper.scrape_all_teams_initial_load(delay=10.0)
        
        if success:
            print("Initial roster load completed successfully!")
        else:
            print("Initial load failed")
            
    elif choice == "2":
        print("\n=== WEEKLY UPDATE - All Teams ===")
        success = scraper.scrape_weekly_roster_updates(delay=10.0)
        
        if success:
            print("Weekly roster update completed successfully!")
        else:
            print("Weekly update failed")
            
    elif choice == "3":
        print("\n=== SELECTIVE UPDATE ===")
        teams_input = input("Enter team IDs separated by commas (e.g., min,pit,cle): ").strip()
        if teams_input:
            selected_teams = [team.strip() for team in teams_input.split(',')]
            success = scraper.scrape_weekly_roster_updates(teams_to_update=selected_teams, delay=10.0)
            
            if success:
                print("Selective roster update completed successfully!")
            else:
                print("Selective update failed")
        else:
            print("No teams specified")
    else:
        print("Invalid choice")
        
    # Display available team codes for reference
    print("\n=== Available Team Codes ===")
    for pfr_id, short_code in scraper.team_mapping.items():
        print(f"{pfr_id} -> {short_code}")