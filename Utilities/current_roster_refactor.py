import os
import requests
import pandas as pd
from bs4 import BeautifulSoup
import time
import psycopg2
from psycopg2.extras import execute_values
from typing import List, Dict
import random

class PFRSeleniumRosterScraperBatched:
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

    def scrape_team_roster(self, team_pfr_id: str, max_retries: int = 2) -> List[Dict]:
        """Use Selenium to scrape 2025 roster page directly with retry logic"""
        for attempt in range(max_retries):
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
                print(f"Scraping {team_shortcode} roster with Selenium (attempt {attempt + 1}/{max_retries})...")
                
                # Try to create driver with automatic ChromeDriver management
                try:
                    from webdriver_manager.chrome import ChromeDriverManager
                    service = Service(ChromeDriverManager().install())
                    driver = webdriver.Chrome(service=service, options=chrome_options)
                except ImportError:
                    print("webdriver-manager not installed. Install with: pip install webdriver-manager")
                    return []
                except Exception as e:
                    print(f"ChromeDriver error on attempt {attempt + 1}: {e}")
                    if attempt < max_retries - 1:
                        time.sleep(10)
                        continue
                    return []
                
                # Avoid detection
                driver.execute_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined})")
                
                # Navigate to page
                driver.get(url)
                print(f"Loaded page: {url}")
                
                # Add random human-like behavior
                time.sleep(random.uniform(2, 5))
                
                # Wait for roster table to load
                wait = WebDriverWait(driver, 20)
                try:
                    table = wait.until(EC.presence_of_element_located((By.ID, "roster")))
                    print("Roster table found!")
                except:
                    print(f"Roster table not found on attempt {attempt + 1} - page may have loaded differently")
                    if attempt < max_retries - 1:
                        if driver:
                            driver.quit()
                        time.sleep(15)
                        continue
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
                    print(f"No players found in roster table on attempt {attempt + 1}")
                    if attempt < max_retries - 1:
                        if driver:
                            driver.quit()
                        time.sleep(10)
                        continue
                    return []
                
            except Exception as e:
                print(f"Selenium error for {team_shortcode} on attempt {attempt + 1}: {e}")
                if attempt < max_retries - 1:
                    if driver:
                        driver.quit()
                    time.sleep(15)
                    continue
                return []
            finally:
                if driver:
                    driver.quit()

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
        """Insert roster data into PostgreSQL database"""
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

    # NEW BATCH METHODS
    def scrape_teams_in_batches(self, batch_size: int = 4, start_batch: int = 0, mode: str = "weekly"):
        """Scrape teams in batches with conservative delays"""
        teams = list(self.team_mapping.keys())
        total_batches = (len(teams) + batch_size - 1) // batch_size
        
        print(f"Will process {len(teams)} teams in {total_batches} batches of {batch_size}")
        print(f"Mode: {'INITIAL LOAD (full replace)' if mode == 'initial' else 'WEEKLY UPDATE (upsert)'}")
        print("Using SELENIUM with conservative batch processing")
        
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
                    
                try:
                    players = self.scrape_team_roster(team_pfr_id)
                    if players:
                        batch_players.extend(players)
                        team_name = self.team_mapping[team_pfr_id]
                        print(f"✓ Batch {batch_num + 1} Progress: {i+1}/{len(batch_teams)} teams completed ({team_name}) - {len(players)} players")
                    else:
                        team_name = self.team_mapping[team_pfr_id]
                        print(f"⚠️ Batch {batch_num + 1} Progress: {i+1}/{len(batch_teams)} teams completed ({team_name}) - FAILED, continuing...")
                        
                except Exception as e:
                    team_name = self.team_mapping[team_pfr_id]
                    print(f"❌ Batch {batch_num + 1} Progress: {i+1}/{len(batch_teams)} teams completed ({team_name}) - ERROR: {str(e)[:50]}...")
                    print(f"   Continuing with next team in batch...")
                
                # Conservative delay between teams within the batch
                if i < len(batch_teams) - 1:
                    delay = random.uniform(20, 35)  # 20-35 seconds between teams
                    print(f"Waiting {delay:.1f} seconds before next team...")
                    time.sleep(delay)
            
            # Process the batch data and create summary
            batch_summary = []
            successful_teams = 0
            failed_teams = 0
            
            for team_pfr_id in batch_teams:
                team_name = self.team_mapping[team_pfr_id]
                team_data = [p for p in batch_players if p['teamid'] == team_name]
                
                if team_data:
                    batch_summary.append(f"  ✓ {team_name}: {len(team_data)} players")
                    successful_teams += 1
                else:
                    batch_summary.append(f"  ❌ {team_name}: FAILED")
                    failed_teams += 1
            
            print(f"\n--- BATCH {batch_num + 1} SUMMARY ---")
            for line in batch_summary:
                print(line)
            print(f"Success rate: {successful_teams}/{len(batch_teams)} teams ({successful_teams/len(batch_teams)*100:.0f}%)")
            
            if batch_players:
                df = pd.DataFrame(batch_players)
                
                if mode == "initial":
                    # For initial load, collect all players and insert at the end
                    all_players_collected.extend(batch_players)
                    print(f"✓ Batch {batch_num + 1}: Collected {len(batch_players)} players (Total: {len(all_players_collected)})")
                else:
                    # For weekly update, upsert immediately
                    success = self.smart_upsert_roster_data_to_db(df)
                    if success:
                        print(f"✓ Batch {batch_num + 1}: Successfully upserted {len(batch_players)} players to database")
                    else:
                        print(f"⚠️ Batch {batch_num + 1}: Database upsert had issues")
            # Optional retry for failed teams in this batch
            failed_team_ids = []
            for team_pfr_id in batch_teams:
                team_name = self.team_mapping[team_pfr_id]
                team_data = [p for p in batch_players if p['teamid'] == team_name]
                if not team_data:
                    failed_team_ids.append(team_pfr_id)
            
            if failed_team_ids and len(failed_team_ids) <= 2:  # Only retry if 1-2 teams failed
                print(f"\nRetrying {len(failed_team_ids)} failed teams from this batch...")
                retry_players = []
                
                for retry_team_id in failed_team_ids:
                    retry_team_name = self.team_mapping[retry_team_id]
                    print(f"Retrying {retry_team_name}...")
                    
                    try:
                        retry_result = self.scrape_team_roster(retry_team_id, max_retries=1)  # Single retry attempt
                        if retry_result:
                            retry_players.extend(retry_result)
                            print(f"✓ Retry successful for {retry_team_name}: {len(retry_result)} players")
                        else:
                            print(f"❌ Retry failed for {retry_team_name}")
                    except Exception as e:
                        print(f"❌ Retry error for {retry_team_name}: {str(e)[:40]}...")
                    
                    time.sleep(random.uniform(15, 25))  # Short delay between retries
                
                if retry_players:
                    batch_players.extend(retry_players)
                    print(f"✓ Batch retry recovered {len(retry_players)} additional players")
                    
                    # Update database with retry results for weekly mode
                    if mode == "weekly":
                        df_retry = pd.DataFrame(retry_players)
                        self.smart_upsert_roster_data_to_db(df_retry)
                    elif mode == "initial":
                        all_players_collected.extend(retry_players)
            
            elif failed_team_ids:
                print(f"Too many failures ({len(failed_team_ids)} teams) - skipping batch retry")
            
            # Long pause between batches (except for last batch)
            if batch_num < total_batches - 1:
                wait_time = random.uniform(120, 180)  # 2-3 minutes between batches
                print(f"\nWaiting {wait_time/60:.1f} minutes before next batch...")
                
                # Show countdown for long waits
                for remaining in range(int(wait_time), 0, -30):
                    if remaining > 30:
                        print(f"  {remaining//60}:{remaining%60:02d} remaining...")
                        time.sleep(30)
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
        
        print(f"\n🎉 All {total_batches} batches completed!")

    def scrape_single_team_ultra_conservative(self, start_team: int = 0, mode: str = "weekly"):
        """Ultra-conservative: one team at a time with very long delays"""
        teams = list(self.team_mapping.keys())
        total_teams = len(teams)
        
        print(f"ULTRA-CONSERVATIVE MODE: Processing {total_teams} teams ONE AT A TIME")
        print(f"Estimated time: {total_teams * 1.5:.0f}-{total_teams * 2:.0f} minutes")
        
        # For initial load, prepare database
        if mode == "initial" and start_team == 0:
            print("Preparing database for initial load...")
            self.add_updated_at_column_if_missing()
            conn = self.connect_to_database()
            if conn:
                self.clear_existing_roster_data(conn)
                conn.close()
        
        all_players_collected = []
        
        for team_num in range(start_team, total_teams):
            team_pfr_id = teams[team_num]
            team_shortcode = self.team_mapping[team_pfr_id]
            
            print(f"\n=== TEAM {team_num + 1}/{total_teams}: {team_shortcode} ===")
            
            try:
                players = self.scrape_team_roster(team_pfr_id)
                
                if players:
                    print(f"✓ {team_shortcode}: {len(players)} players found")
                    
                    if mode == "initial":
                        all_players_collected.extend(players)
                        print(f"  Total collected: {len(all_players_collected)} players")
                    else:
                        # Immediate upsert for weekly mode
                        df = pd.DataFrame(players)
                        success = self.smart_upsert_roster_data_to_db(df)
                        if success:
                            print(f"  ✓ Database updated for {team_shortcode}")
                        else:
                            print(f"  ⚠️ Database issues for {team_shortcode}")
                else:
                    print(f"⚠️ {team_shortcode}: No players found - continuing to next team")
                    
            except Exception as e:
                print(f"❌ {team_shortcode}: ERROR - {str(e)[:60]}...")
                print(f"   Continuing to next team...")
            
            # Ultra-conservative delay between teams
            if team_num < total_teams - 1:
                delay = random.uniform(60, 90)  # 1-1.5 minutes between teams
                print(f"Waiting {delay/60:.1f} minutes before next team...")
                time.sleep(delay)
        
        # Final database insert for initial mode
        if mode == "initial" and all_players_collected:
            print(f"\n=== FINAL DATABASE INSERT ===")
            df_all = pd.DataFrame(all_players_collected)
            success = self.insert_roster_data_to_db(df_all)
            if success:
                print(f"🎉 INITIAL LOAD completed! {len(all_players_collected)} total players inserted")
        
        print(f"\n🎉 All teams completed!")

    # LEGACY METHODS (for backward compatibility)
    def scrape_all_teams_initial_load(self, delay: float = 10.0) -> bool:
        """Legacy method - now uses batch processing"""
        print("Using legacy method - switching to batch processing for better reliability")
        self.scrape_teams_in_batches(batch_size=4, start_batch=0, mode="initial")
        return True

    def scrape_weekly_roster_updates(self, teams_to_update: List[str] = None, delay: float = 10.0) -> bool:
        """Legacy method - now uses batch processing"""
        if teams_to_update is None:
            print("Using legacy method - switching to batch processing for better reliability")
            self.scrape_teams_in_batches(batch_size=4, start_batch=0, mode="weekly")
            return True
        else:
            # Handle selective updates
            print(f"SELECTIVE UPDATE for {len(teams_to_update)} teams")
            all_players = []
            
            for i, team_pfr_id in enumerate(teams_to_update):
                if team_pfr_id not in self.team_mapping:
                    print(f"Unknown team ID: {team_pfr_id}, skipping...")
                    continue
                    
                players = self.scrape_team_roster(team_pfr_id)
                all_players.extend(players)
                
                team_name = self.team_mapping[team_pfr_id]
                print(f"Progress: {i+1}/{len(teams_to_update)} teams completed ({team_name})")
                
                if i < len(teams_to_update) - 1:
                    delay_time = random.uniform(25, 40)
                    print(f"Waiting {delay_time:.1f} seconds before next team...")
                    time.sleep(delay_time)
            
            if all_players:
                df = pd.DataFrame(all_players)
                success = self.smart_upsert_roster_data_to_db(df)
                return success
            return False

# Usage
if __name__ == "__main__":
    scraper = PFRSeleniumRosterScraperBatched()
    
    print("=== NFL ROSTER SCRAPER (BATCHED SELENIUM VERSION) ===")
    print("Enhanced version of the working scraper with batch processing")
    print()
    print("=== Choose Your Operation ===")
    print("1. BATCH INITIAL LOAD - Process teams in small batches (recommended)")
    print("2. BATCH WEEKLY UPDATE - Process teams in small batches")
    print("3. ULTRA-CONSERVATIVE - One team at a time with long delays")
    print("4. SELECTIVE UPDATE - Update specific teams only")
    print("5. LEGACY INITIAL LOAD - Original method (now uses batching)")
    print("6. LEGACY WEEKLY UPDATE - Original method (now uses batching)")
    
    choice = input("Enter your choice (1-6): ").strip()
    
    if choice == "1":
        print("\n=== BATCH INITIAL LOAD ===")
        try:
            batch_size = int(input("Teams per batch (recommended 3-5): "))
            start_batch = int(input("Start from batch number (0 for beginning): "))
            scraper.scrape_teams_in_batches(batch_size=batch_size, start_batch=start_batch, mode="initial")
        except ValueError:
            print("Invalid input. Using defaults: batch_size=4, start_batch=0")
            scraper.scrape_teams_in_batches(batch_size=4, start_batch=0, mode="initial")
        except KeyboardInterrupt:
            print("\nOperation cancelled by user.")
        
    elif choice == "2":
        print("\n=== BATCH WEEKLY UPDATE ===")
        try:
            batch_size = int(input("Teams per batch (recommended 3-5): "))
            start_batch = int(input("Start from batch number (0 for beginning): "))
            scraper.scrape_teams_in_batches(batch_size=batch_size, start_batch=start_batch, mode="weekly")
        except ValueError:
            print("Invalid input. Using defaults: batch_size=4, start_batch=0")
            scraper.scrape_teams_in_batches(batch_size=4, start_batch=0, mode="weekly")
        except KeyboardInterrupt:
            print("\nOperation cancelled by user.")
        
    elif choice == "3":
        print("\n=== ULTRA-CONSERVATIVE MODE ===")
        print("This will take 1.5-2 hours but should be most reliable")
        confirm = input("Continue? (y/n): ").strip().lower()
        if confirm == 'y':
            try:
                start_team = int(input("Start from team number (0 for beginning): "))
                mode = input("Mode - 'initial' or 'weekly' (default: weekly): ").strip() or "weekly"
                scraper.scrape_single_team_ultra_conservative(start_team=start_team, mode=mode)
            except ValueError:
                print("Invalid input. Using defaults.")
                scraper.scrape_single_team_ultra_conservative(start_team=0, mode="weekly")
            except KeyboardInterrupt:
                print("\nOperation cancelled by user.")
        
    elif choice == "4":
        print("\n=== SELECTIVE UPDATE ===")
        teams_input = input("Enter team IDs separated by commas (e.g., min,pit,cle): ").strip()
        if teams_input:
            selected_teams = [team.strip() for team in teams_input.split(',')]
            success = scraper.scrape_weekly_roster_updates(teams_to_update=selected_teams)
            
            if success:
                print("✓ Selective roster update completed successfully!")
            else:
                print("⚠️ Selective update had some issues")
        else:
            print("No teams specified")
    
    elif choice == "5":
        print("\n=== LEGACY INITIAL LOAD ===")
        scraper.add_updated_at_column_if_missing()
        success = scraper.scrape_all_teams_initial_load(delay=10.0)
        
        if success:
            print("Initial roster load completed successfully!")
        else:
            print("Initial load failed")
            
    elif choice == "6":
        print("\n=== LEGACY WEEKLY UPDATE ===")
        success = scraper.scrape_weekly_roster_updates(delay=10.0)
        
        if success:
            print("Weekly roster update completed successfully!")
        else:
            print("Weekly update failed")
    else:
        print("Invalid choice")
        
    # Display available team codes for reference
    print("\n=== Available Team Codes ===")
    for pfr_id, short_code in scraper.team_mapping.items():
        print(f"{pfr_id} -> {short_code}")