import os
import requests
import pandas as pd
from bs4 import BeautifulSoup
import time
import psycopg2
from psycopg2.extras import execute_values
from typing import List, Dict
import random
import urllib3
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import ssl
import certifi


class PFRRequestsRosterScraper:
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
        
        # Setup robust requests session
        self.session = self._create_robust_session()

    def _create_robust_session(self):
        """Create a robust requests session with SSL and retry handling"""
        session = requests.Session()
        
        # Disable SSL warnings
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        
        # Set up retry strategy
        retry_strategy = Retry(
            total=3,
            backoff_factor=2,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["HEAD", "GET", "OPTIONS"]
        )
        
        adapter = HTTPAdapter(max_retries=retry_strategy)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        
        # Set headers to mimic a real browser
        session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.5',
            'Accept-Encoding': 'gzip, deflate',
            'Connection': 'keep-alive',
            'Upgrade-Insecure-Requests': '1',
        })
        
        # SSL configuration - try to avoid handshake issues
        session.verify = False  # Disable SSL verification as last resort
        
        return session

    def connect_to_database(self):
        """Establish connection to PostgreSQL database"""
        try:
            conn = psycopg2.connect(**self.DB_PARAMS)
            print("Successfully connected to database")
            return conn
        except Exception as e:
            print(f"Error connecting to database: {e}")
            return None

    def scrape_team_roster_requests(self, team_pfr_id: str, max_retries: int = 3) -> List[Dict]:
        """Use requests to scrape 2025 roster page directly"""
        
        team_shortcode = self.team_mapping.get(team_pfr_id, team_pfr_id.upper())
        url = f"https://www.pro-football-reference.com/teams/{team_pfr_id}/2025_roster.htm"
        
        for attempt in range(max_retries):
            try:
                print(f"Scraping {team_shortcode} roster with requests (attempt {attempt + 1}/{max_retries})...")
                
                # Add random delay to mimic human behavior
                time.sleep(random.uniform(2, 5))
                
                # Make the request
                response = self.session.get(url, timeout=30)
                
                if response.status_code == 200:
                    print(f"Successfully loaded page: {url}")
                    
                    # Parse with BeautifulSoup
                    soup = BeautifulSoup(response.content, 'html.parser')
                    
                    # Extract players
                    players = self._extract_players_from_roster(soup, team_shortcode, team_pfr_id)
                    
                    if players:
                        print(f"Successfully extracted {len(players)} players")
                        return players
                    else:
                        print(f"No players found on attempt {attempt + 1}")
                        if attempt < max_retries - 1:
                            time.sleep(5)
                            continue
                        return []
                        
                elif response.status_code == 429:
                    print(f"Rate limited (429) on attempt {attempt + 1}")
                    if attempt < max_retries - 1:
                        wait_time = (2 ** attempt) * 10  # Exponential backoff
                        print(f"Waiting {wait_time} seconds before retry...")
                        time.sleep(wait_time)
                        continue
                    return []
                    
                else:
                    print(f"HTTP {response.status_code} on attempt {attempt + 1}")
                    if attempt < max_retries - 1:
                        time.sleep(8)
                        continue
                    return []
                    
            except requests.exceptions.SSLError as e:
                print(f"SSL error for {team_shortcode} on attempt {attempt + 1}: {e}")
                if attempt < max_retries - 1:
                    print(f"Retrying with different SSL settings...")
                    time.sleep(10)
                    continue
                return []
                
            except requests.exceptions.Timeout as e:
                print(f"Timeout error for {team_shortcode} on attempt {attempt + 1}: {e}")
                if attempt < max_retries - 1:
                    time.sleep(8)
                    continue
                return []
                
            except requests.exceptions.ConnectionError as e:
                print(f"Connection error for {team_shortcode} on attempt {attempt + 1}: {e}")
                if attempt < max_retries - 1:
                    time.sleep(12)
                    continue
                return []
                
            except Exception as e:
                print(f"General error for {team_shortcode} on attempt {attempt + 1}: {e}")
                if attempt < max_retries - 1:
                    time.sleep(5)
                    continue
                return []

        return []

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
        """Insert roster data into PostgreSQL database (for initial load)"""
        if df.empty:
            print("No data to insert into database")
            return False
        
        conn = self.connect_to_database()
        if not conn:
            return False
        
        try:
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
        """Manual upsert - updates existing players, inserts new ones"""
        if df.empty:
            print("No data to upsert into database")
            return False
        
        conn = self.connect_to_database()
        if not conn:
            return False
        
        try:
            cursor = conn.cursor()
            
            updated_count = 0
            inserted_count = 0
            
            for _, row in df.iterrows():
                # Check if player exists
                cursor.execute(
                    "SELECT id FROM stats.currentseasonroster WHERE playerid = %s",
                    (row['playerid'],)
                )
                existing = cursor.fetchone()
                
                if existing:
                    # Update existing player
                    update_query = """
                    UPDATE stats.currentseasonroster 
                    SET playername = %s,
                        teamid = %s,
                        status = %s,
                        position = %s,
                        games_played = %s,
                        games_started = %s,
                        years = %s,
                        av = %s,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE playerid = %s
                    """
                    
                    cursor.execute(update_query, (
                        row['playername'],
                        row['teamid'],
                        row['status'] if pd.notna(row['status']) and row['status'] != '' else None,
                        row['position'] if pd.notna(row['position']) and row['position'] != '' else None,
                        row['games_played'] if pd.notna(row['games_played']) else None,
                        row['games_started'] if pd.notna(row['games_started']) else None,
                        row['years'] if pd.notna(row['years']) and row['years'] != '' else None,
                        row['av'] if pd.notna(row['av']) else None,
                        row['playerid']
                    ))
                    updated_count += 1
                    
                else:
                    # Insert new player
                    insert_query = """
                    INSERT INTO stats.currentseasonroster 
                    (playername, playerid, teamid, status, position, games_played, games_started, years, av)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """
                    
                    cursor.execute(insert_query, (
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
                    inserted_count += 1
            
            conn.commit()
            print(f"Successfully updated {updated_count} players and inserted {inserted_count} new players")
            
            cursor.close()
            conn.close()
            return True
            
        except Exception as e:
            print(f"Error in manual upsert: {e}")
            if conn:
                conn.rollback()
                conn.close()
            return False

    def scrape_teams_one_per_batch(self, start_team: int = 0, mode: str = "weekly"):
        """Scrape teams one at a time with long delays between each (most conservative approach)"""
        teams = list(self.team_mapping.keys())
        total_teams = len(teams)
        
        print(f"Will process {total_teams} teams ONE AT A TIME with long delays")
        print(f"Mode: {'INITIAL LOAD (full replace)' if mode == 'initial' else 'WEEKLY UPDATE (upsert)'}")
        print("Using REQUESTS method with maximum delays to avoid any SSL/rate limit issues")
        
        # For initial load, clear database once at the beginning
        if mode == "initial" and start_team == 0:
            print("Preparing database for initial load...")
            self.add_updated_at_column_if_missing()
            conn = self.connect_to_database()
            if conn:
                self.clear_existing_roster_data(conn)
                conn.close()
        
        all_players_collected = []  # For initial load mode
        
        for team_num in range(start_team, total_teams):
            team_pfr_id = teams[team_num]
            team_shortcode = self.team_mapping[team_pfr_id]
            
            print(f"\n=== TEAM {team_num + 1}/{total_teams}: {team_shortcode} ===")
            print(f"Pro Football Reference ID: {team_pfr_id}")
            
            # Scrape this single team
            players = self.scrape_team_roster_requests(team_pfr_id)
            
            if players:
                print(f"✓ Successfully scraped {len(players)} players from {team_shortcode}")
                
                if mode == "initial":
                    # For initial load, collect all players
                    all_players_collected.extend(players)
                    print(f"  Total collected so far: {len(all_players_collected)} players")
                else:
                    # For weekly update, upsert immediately for this team
                    df = pd.DataFrame(players)
                    success = self.smart_upsert_roster_data_to_db(df)
                    if success:
                        print(f"  ✓ Successfully upserted {len(players)} players to database")
                    else:
                        print(f"  ⚠️ Database upsert had issues for {team_shortcode}")
            else:
                print(f"⚠️ No players found for {team_shortcode}")
            
            # Long pause between teams (except for last team)
            if team_num < total_teams - 1:
                wait_time = random.uniform(45, 75)  # 45-75 seconds between teams
                print(f"\nWaiting {wait_time:.1f} seconds before next team to avoid any rate limiting...")
                
                # Show countdown for long waits
                for remaining in range(int(wait_time), 0, -10):
                    if remaining > 10:
                        print(f"  {remaining} seconds remaining...")
                        time.sleep(10)
                    else:
                        time.sleep(remaining)
                        break
        
        # For initial load, insert all collected players at once
        if mode == "initial" and all_players_collected:
            print(f"\n=== FINAL DATABASE INSERT ===")
            df_all = pd.DataFrame(all_players_collected)
            success = self.insert_roster_data_to_db(df_all)
            if success:
                print(f"🎉 INITIAL LOAD completed! {len(all_players_collected)} total players inserted")
            else:
                print("❌ Initial load database insert failed")
        
        print(f"\n🎉 All {total_teams} teams completed!")

    def scrape_teams_in_batches(self, batch_size: int = 1, start_batch: int = 0, mode: str = "weekly"):
        """Scrape teams in smaller batches with pause between batches"""
        teams = list(self.team_mapping.keys())
        total_batches = (len(teams) + batch_size - 1) // batch_size
        
        print(f"Will process {len(teams)} teams in {total_batches} batches of {batch_size}")
        print(f"Mode: {'INITIAL LOAD (full replace)' if mode == 'initial' else 'WEEKLY UPDATE (upsert)'}")
        print("Using REQUESTS method (no Selenium) to avoid SSL issues")
        
        # For initial load, clear database once at the beginning
        if mode == "initial" and start_batch == 0:
            print("Preparing database for initial load...")
            self.add_updated_at_column_if_missing()
            conn = self.connect_to_database()
            if conn:
                self.clear_existing_roster_data(conn)
                conn.close()
        
        all_players_collected = []  # For initial load mode
        
        for batch_num in range(start_batch, total_batches):
            start_idx = batch_num * batch_size
            end_idx = min(start_idx + batch_size, len(teams))
            batch_teams = teams[start_idx:end_idx]
            
            print(f"\n=== BATCH {batch_num + 1}/{total_batches} ===")
            print(f"Teams: {[self.team_mapping[t] for t in batch_teams]}")
            
            # Scrape this batch
            batch_players = []
            for i, team_pfr_id in enumerate(batch_teams):
                if team_pfr_id not in self.team_mapping:
                    print(f"Unknown team ID: {team_pfr_id}, skipping...")
                    continue
                    
                players = self.scrape_team_roster_requests(team_pfr_id)
                batch_players.extend(players)
                
                team_name = self.team_mapping[team_pfr_id]
                print(f"Batch {batch_num + 1} Progress: {i+1}/{len(batch_teams)} teams completed ({team_name})")
                
                # Delay between teams within the batch
                if i < len(batch_teams) - 1:
                    print(f"Waiting 15 seconds before next team...")
                    time.sleep(15)
            
            # Process the batch data
            if batch_players:
                df = pd.DataFrame(batch_players)
                
                if mode == "initial":
                    # For initial load, collect all players and insert at the end
                    all_players_collected.extend(batch_players)
                    print(f"✓ Batch {batch_num + 1}: Collected {len(batch_players)} players")
                else:
                    # For weekly update, upsert immediately
                    success = self.smart_upsert_roster_data_to_db(df)
                    if success:
                        print(f"✓ Batch {batch_num + 1}: Successfully upserted {len(batch_players)} players")
                    else:
                        print(f"⚠️ Batch {batch_num + 1}: Had issues but continuing...")
            else:
                print(f"⚠️ Batch {batch_num + 1}: No players collected")
            
            # Pause between batches (except for last batch)
            if batch_num < total_batches - 1:
                print(f"\nWaiting 2 minutes before next batch to avoid rate limiting...")
                time.sleep(120)  # 2 minute break between batches
        
        # For initial load, insert all collected players at once
        if mode == "initial" and all_players_collected:
            print(f"\n=== FINAL DATABASE INSERT ===")
            df_all = pd.DataFrame(all_players_collected)
            success = self.insert_roster_data_to_db(df_all)
            if success:
                print(f"🎉 INITIAL LOAD completed! {len(all_players_collected)} total players inserted")
            else:
                print("❌ Initial load database insert failed")
        
        print(f"\n🎉 All {total_batches} batches completed!")

    def test_connection(self, test_team: str = "min"):
        """Test basic connection with a single team using requests"""
        print(f"=== CONNECTION TEST (REQUESTS METHOD) ===")
        print(f"Testing connection with {test_team} team...")
        
        try:
            players = self.scrape_team_roster_requests(test_team, max_retries=2)
            if players:
                print(f"✓ SUCCESS: Found {len(players)} players")
                print("First few players:")
                for i, player in enumerate(players[:3]):
                    print(f"  {i+1}. {player['playername']} - {player['position']}")
                return True
            else:
                print("✗ FAILED: No players found")
                return False
        except Exception as e:
            print(f"✗ FAILED: {e}")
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
    scraper = PFRRequestsRosterScraper()
    
    print("=== NFL ROSTER SCRAPER (REQUESTS VERSION) ===")
    print("This version uses requests instead of Selenium to avoid SSL handshake issues")
    print()
    print("=== Choose Your Operation ===")
    print("1. INITIAL LOAD - Clear database and load all teams one by one (most conservative)")
    print("2. WEEKLY UPDATE - Update all teams one by one (most conservative)")  
    print("3. BATCH MODE - Process teams in larger batches (for when SSL issues are resolved)")
    print("4. SELECTIVE UPDATE - Update specific teams only")
    print("5. CONNECTION TEST - Test setup with one team (recommended first)")
    
    choice = input("Enter your choice (1-5): ").strip()
    
    if choice == "1":
        print("\n=== ULTRA-CONSERVATIVE INITIAL LOAD ===")
        print("This will process all 32 teams ONE AT A TIME with 45-75 second delays")
        print("Total estimated time: ~45-60 minutes")
        confirm = input("Continue? (y/n): ").strip().lower()
        if confirm == 'y':
            try:
                start_team = int(input("Start from team number (0 for beginning): "))
                scraper.scrape_teams_one_per_batch(start_team=start_team, mode="initial")
            except ValueError:
                print("Invalid input. Please enter numbers only.")
            except KeyboardInterrupt:
                print("\nOperation cancelled by user.")
        else:
            print("Operation cancelled.")
        
    elif choice == "2":
        print("\n=== ULTRA-CONSERVATIVE WEEKLY UPDATE ===")
        print("This will process all 32 teams ONE AT A TIME with 45-75 second delays")
        print("Total estimated time: ~45-60 minutes")
        confirm = input("Continue? (y/n): ").strip().lower()
        if confirm == 'y':
            try:
                start_team = int(input("Start from team number (0 for beginning): "))
                scraper.scrape_teams_one_per_batch(start_team=start_team, mode="weekly")
            except ValueError:
                print("Invalid input. Please enter numbers only.")
            except KeyboardInterrupt:
                print("\nOperation cancelled by user.")
        else:
            print("Operation cancelled.")
        
    elif choice == "3":
        print("\n=== BATCH MODE (for when SSL issues are resolved) ===")
        try:
            batch_size = int(input("Teams per batch (recommended 3-6): "))
            start_batch = int(input("Start from batch number (0 for beginning): "))
            mode = input("Mode - 'initial' or 'weekly' (default: weekly): ").strip() or "weekly"
            scraper.scrape_teams_in_batches(batch_size=batch_size, start_batch=start_batch, mode=mode)
        except ValueError:
            print("Invalid input. Please enter numbers only.")
        except KeyboardInterrupt:
            print("\nOperation cancelled by user.")
        
    elif choice == "4":
        print("\n=== SELECTIVE UPDATE ===")
        teams_input = input("Enter team IDs separated by commas (e.g., min,pit,cle): ").strip()
        if teams_input:
            selected_teams = [team.strip() for team in teams_input.split(',')]
            
            # Scrape selected teams with conservative delays
            all_players = []
            for i, team_pfr_id in enumerate(selected_teams):
                if team_pfr_id not in scraper.team_mapping:
                    print(f"Unknown team ID: {team_pfr_id}, skipping...")
                    continue
                    
                players = scraper.scrape_team_roster_requests(team_pfr_id)
                all_players.extend(players)
                
                team_name = scraper.team_mapping[team_pfr_id]
                print(f"Selective Update Progress: {i+1}/{len(selected_teams)} teams completed ({team_name})")
                
                if i < len(selected_teams) - 1:
                    wait_time = random.uniform(30, 45)  # Conservative delay for selective updates
                    print(f"Waiting {wait_time:.1f} seconds before next team...")
                    time.sleep(wait_time)
            
            # Upsert the results
            if all_players:
                df = pd.DataFrame(all_players)
                success = scraper.smart_upsert_roster_data_to_db(df)
                if success:
                    print("✓ Selective roster update completed successfully!")
                else:
                    print("⚠️ Selective update had some issues")
            else:
                print("No players were scraped for selective update")
        else:
            print("No teams specified")
    
    elif choice == "5":
        print("\n=== CONNECTION TEST ===")
        test_team = input("Enter team ID to test (default: min): ").strip() or "min"
        success = scraper.test_connection(test_team)
        
        if success:
            print("✓ Connection test passed! You can proceed with operations.")
            print("RECOMMENDATION: Start with option 1 or 2 (ultra-conservative mode)")
        else:
            print("✗ Connection test failed. Check your internet connection.")
    else:
        print("Invalid choice")
        
    # Display available team codes for reference
    print("\n=== Available Team Codes ===")
    for pfr_id, short_code in scraper.team_mapping.items():
        print(f"{pfr_id} -> {short_code}")