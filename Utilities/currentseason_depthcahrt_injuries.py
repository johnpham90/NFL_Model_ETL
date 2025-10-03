import requests
from bs4 import BeautifulSoup
import pandas as pd
import psycopg2
from typing import Dict, List, Optional, Tuple
import time
from datetime import datetime
from difflib import SequenceMatcher
from collections import defaultdict
import re

class ESPNDepthUpdater:
    def __init__(self):
        # Database connection parameters
        self.DB_PARAMS = {
            "host": "db.dznwitnvhigmzjagvavn.supabase.co",
            "database": "postgres",
            "user": "postgres",
            "password": "Football1!",
            "port": 5432
        }
        
        # Team mapping from ESPN to your database format
        self.team_mapping = {
            'KC': 'KAN', 'NE': 'NWE', 'GB': 'GNB', 'SF': 'SFO', 
            'NO': 'NOR', 'TB': 'TAM', 'LV': 'LVR',
            'ARI': 'ARI', 'ATL': 'ATL', 'BAL': 'BAL', 'BUF': 'BUF',
            'CAR': 'CAR', 'CHI': 'CHI', 'CIN': 'CIN', 'CLE': 'CLE',
            'DAL': 'DAL', 'DEN': 'DEN', 'DET': 'DET', 'HOU': 'HOU',
            'IND': 'IND', 'JAX': 'JAX', 'LAC': 'LAC', 'MIA': 'MIA',
            'MIN': 'MIN', 'NYG': 'NYG', 'NYJ': 'NYJ', 'PHI': 'PHI',
            'PIT': 'PIT', 'SEA': 'SEA', 'TEN': 'TEN', 'WSH': 'WAS', 'LAR': "LAR"
        }
        
        # Position categories for priority sorting
        self.position_categories = {
            # Offense
            'QB': 'OFF', 'RB': 'OFF', 'WR': 'OFF', 'TE': 'OFF',
            'C': 'OFF', 'LG': 'OFF', 'RG': 'OFF', 'LT': 'OFF', 'RT': 'OFF',
            'FB': 'OFF', 'OL': 'OFF',

            # Defense
            'LDE': 'DEF', 'RDE': 'DEF', 'LDT': 'DEF', 'RDT': 'DEF', 'NT': 'DEF',
            'MLB': 'DEF', 'WLB': 'DEF', 'SLB': 'DEF', 'LILB': 'DEF', 'RILB': 'DEF',
            'LCB': 'DEF', 'RCB': 'DEF', 'NB': 'DEF', 'FS': 'DEF', 'SS': 'DEF',
            'CB': 'DEF', 'S': 'DEF', 'LB': 'DEF', 'DE': 'DEF', 'DT': 'DEF',

            # Special Teams
            'K': 'ST', 'PK': 'ST', 'P': 'ST', 'LS': 'ST', 'KR': 'ST', 'PR': 'ST', 'H': 'ST'
        }

        # Request headers to avoid being blocked
        self.headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36'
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


    def is_status_indicator(self, text: str) -> bool:
        """Check if text is a status indicator rather than a player name"""
        status_indicators = {'Q', 'O', 'SUSP', 'IR', 'PUP', 'NFI', 'DOUBTFUL', 'QUESTIONABLE', 'OUT', 'SUSPENDED'}
        return text.upper().strip() in status_indicators

    def clean_player_name(self, name: str) -> str:
        if not name:
            return ""

        # remove things like " - Q", "(Questionable)", "Q" at the very end
        name = re.sub(r'\s*(?:[-–]\s*)?(?:\(|\[)?\s*(Q|O|IR|SUSP|PUP|NFI|QUESTIONABLE|DOUBTFUL|OUT|SUSPENDED)\s*(?:\)|\])?\s*$', '', name, flags=re.IGNORECASE)

        # collapse whitespace
        name = ' '.join(name.split())
        return name.strip()

    def scrape_team_depth_chart(self, espn_team_code: str) -> List[Dict]:
        """Scrape depth chart for a single team from ESPN"""
        url = f"https://www.espn.com/nfl/team/depth/_/name/{espn_team_code.lower()}"
        
        try:
            print(f"Scraping {espn_team_code} from {url}")
            response = requests.get(url, headers=self.headers, timeout=10)
            response.raise_for_status()
            
            soup = BeautifulSoup(response.content, 'html.parser')
            
            # Find all tables
            tables = soup.find_all('table')
            depth_data = []
            
            print(f"Found {len(tables)} tables")
            
            # ESPN uses pairs of tables: position table + player data table
            i = 0
            while i < len(tables) - 1:
                position_table = tables[i]
                player_table = tables[i + 1]
                
                # Check if this looks like a position + player table pair
                pos_headers = position_table.find_all('th')
                player_headers = player_table.find_all('th')
                
                # Position table should have empty or minimal headers
                # Player table should have headers like 'Starter', '2nd', '3rd', '4th'
                pos_header_text = [th.get_text(strip=True) for th in pos_headers]
                player_header_text = [th.get_text(strip=True) for th in player_headers]
                
                print(f"Table {i+1} headers: {pos_header_text}")
                print(f"Table {i+2} headers: {player_header_text}")
                
                # Check if this is a position/player table pair
                if (len(pos_header_text) <= 1 and 
                    any(header in player_header_text for header in ['Starter', '2nd', '3rd', '4th'])):
                    
                    print(f"Processing position/player table pair {i+1}/{i+2}")
                    
                    # Get positions from first table
                    pos_tbody = position_table.find('tbody')
                    player_tbody = player_table.find('tbody')
                    
                    if pos_tbody and player_tbody:
                        pos_rows = pos_tbody.find_all('tr')
                        player_rows = player_tbody.find_all('tr')
                        
                        # Match up position rows with player rows
                        for pos_row, player_row in zip(pos_rows, player_rows):
                            # Get position from first table
                            pos_cells = pos_row.find_all(['td', 'th'])
                            if not pos_cells:
                                continue
                            
                            position = pos_cells[0].get_text(strip=True)
                            if not position or len(position) > 5:
                                continue
                            
                            print(f"  Processing position: {position}")
                            
                            # Get players from second table
                            player_cells = player_row.find_all(['td', 'th'])
                            
                            for depth_index, cell in enumerate(player_cells, start=1):
                                cell_text = cell.get_text(strip=True)
                                if not cell_text or cell_text == '-':
                                    continue
                                
                                # --- Injury badge extractor ---
                                injury_status = None
                                badge_found = False
                                mapping = {
                                    'QUESTIONABLE': 'Q',
                                    'DOUBTFUL': 'D',
                                    'OUT': 'O',
                                    'SUSPENDED': 'SUSP',
                                    'INJURED RESERVE': 'IR',
                                    'RESERVE/INJURED': 'IR'
                                }

                                badge = cell.find(lambda t: (
                                    t.name == 'span' and 'class' in t.attrs and
                                    any('nfl-injuries-status' in cls for cls in t['class'])
                                ))
                                if badge:
                                    raw = (badge.get('aria-label') or badge.get('title') or badge.get_text(strip=True) or '').strip().upper()
                                    raw = mapping.get(raw, raw)
                                    # Only allow these from the badge
                                    if raw in {'Q', 'D', 'O', 'IR', 'SUSP', 'PUP', 'NFI'}:
                                        injury_status = raw
                                        badge_found = True

                                # Fallback: explicit full words only (NO single letters)
                                if not injury_status:
                                    cell_text_upper = (cell.get_text(" ", strip=True) or '').upper()
                                    m = re.search(
                                        r'\b(QUESTIONABLE|DOUBTFUL|OUT|SUSPENDED|INJURED RESERVE|RESERVE/INJURED|IR|SUSP|PUP|NFI)\b$',
                                        cell_text_upper
                                    )
                                    if m:
                                        raw = m.group(1)
                                        injury_status = mapping.get(raw, raw)

                                # Normalize and final gate (do not accept 'O'/'Q' unless from badge or full word)
                                def _norm(s: Optional[str]) -> Optional[str]:
                                    if not s: return None
                                    s = s.upper()
                                    s = mapping.get(s, s)
                                    return s if s in {'Q','D','O','IR','SUSP','PUP','NFI'} else None

                                injury_status = _norm(injury_status)

                                # Extra safety: if the status is a single letter and we didn't see a badge,
                                # reject it (prevents ESPN's trailing unit glyphs O/D from being misread).
                                if injury_status in {'O', 'Q', 'D'} and not badge_found:
                                    injury_status = None
                                                                

                                
                                # Clean up and validate injury status
                                if injury_status:
                                    injury_status = injury_status.strip().upper()
                                    valid_statuses = ['Q', 'D', 'O', 'IR', 'SUSP', 'PUP', 'NFI', 'OUT', 'QUESTIONABLE', 'DOUBTFUL', 'SUSPENDED']
                                    if injury_status not in valid_statuses:
                                        injury_status = None


                                # Debug output
                                if injury_status:
                                    print(f"    ✓ Found injury status '{injury_status}' for: {cell_text[:40]}...")
                                
                                
                                # Look for player links
                                player_links = cell.find_all('a')
                                
                                if player_links:
                                    for link in player_links:
                                        player_name = link.get_text(strip=True)
                                        if player_name and not self.is_status_indicator(player_name):
                                            clean_name = self.clean_player_name(player_name)
                                            if clean_name:
                                                depth_data.append({
                                                    'team': espn_team_code,
                                                    'db_team_code': self.team_mapping.get(espn_team_code, espn_team_code),
                                                    'position': position,
                                                    'player_name': clean_name,
                                                    'depth_rank': depth_index,
                                                    'injury_status': injury_status,
                                                    'raw_text': cell_text
                                                })
                                                injury_note = f" (injury: {injury_status})" if injury_status else ""
                                                print(f"    Added: {clean_name} ({position}, Depth {depth_index}){injury_note}")
                                else:
                                    # Handle cases where player name is just text
                                    if not self.is_status_indicator(cell_text):
                                        clean_name = self.clean_player_name(cell_text)
                                        if clean_name:
                                            depth_data.append({
                                                'team': espn_team_code,
                                                'db_team_code': self.team_mapping.get(espn_team_code, espn_team_code),
                                                'position': position,
                                                'player_name': clean_name,
                                                'depth_rank': depth_index,
                                                'injury_status': injury_status,
                                                'raw_text': cell_text
                                            })
                                            injury_note = f" (injury: {injury_status})" if injury_status else ""
                                            print(f"    Added: {clean_name} ({position}, Depth {depth_index}){injury_note}")
                    
                    # Skip the next table since we processed it as a pair
                    i += 2
                else:
                    # Not a position/player pair, move to next table
                    i += 1
            
            print(f"Found {len(depth_data)} depth chart entries for {espn_team_code}")
            return depth_data
            
        except requests.RequestException as e:
            print(f"Error fetching {espn_team_code}: {e}")
            return []
        except Exception as e:
            print(f"Error parsing {espn_team_code}: {e}")
            return []

    def fetch_all_depth_charts(self) -> List[Dict]:
        """Scrape depth charts for all NFL teams"""
        all_depth_data = []
        failed_teams = []
        
        print(f"Starting to scrape depth charts for {len(self.team_mapping)} teams...")
        
        for i, (espn_code, db_code) in enumerate(self.team_mapping.items()):
            print(f"\nProgress: {i+1}/{len(self.team_mapping)} - Processing {espn_code} ({db_code})")
            
            team_data = self.scrape_team_depth_chart(espn_code)
            
            if team_data:
                all_depth_data.extend(team_data)
                print(f"✓ Successfully scraped {len(team_data)} entries for {espn_code}")
            else:
                failed_teams.append(espn_code)
                print(f"✗ Failed to scrape {espn_code}")
            
            # Be respectful to ESPN's servers
            time.sleep(1)
        
        print(f"\n{'='*50}")
        print(f"SCRAPING SUMMARY")
        print(f"{'='*50}")
        print(f"Total entries scraped: {len(all_depth_data)}")
        print(f"Successful teams: {len(self.team_mapping) - len(failed_teams)}/{len(self.team_mapping)}")
        
        if failed_teams:
            print(f"Failed teams: {', '.join(failed_teams)}")
        
        # Show sample data
        if all_depth_data:
            print(f"\nSample scraped data:")
            for i, sample in enumerate(all_depth_data[:5]):
                injury_note = f" [{sample['injury_status']}]" if sample.get('injury_status') else ""
                print(f"  {i+1}. {sample['player_name']} ({sample['db_team_code']} {sample['position']}, Depth {sample['depth_rank']}){injury_note}")
        
        return all_depth_data

    def get_current_roster(self) -> pd.DataFrame:
        """Get current roster from database"""
        conn = self.connect_to_database()
        if not conn:
            return pd.DataFrame()
        
        try:
            query = """
            SELECT playerid, playername, teamid, position, injury_status
            FROM stats.currentseasonroster
            """
            
            df = pd.read_sql_query(query, conn)
            conn.close()
            print(f"Retrieved {len(df)} players from current roster")
            
            return df
            
        except Exception as e:
            print(f"Error retrieving roster: {e}")
            if conn:
                conn.close()
            return pd.DataFrame()

    def similarity_score(self, name1: str, name2: str) -> float:
        """Calculate similarity between two names"""
        if not name1 or not name2:
            return 0.0
        
        # Clean names: remove common suffixes, convert to lowercase
        def clean_name(name):
            return (name.lower()
                   .replace(' jr.', '').replace(' jr', '')
                   .replace(' sr.', '').replace(' sr', '')
                   .replace(' iii', '').replace(' ii', '')
                   .replace('.', '').strip())
        
        name1_clean = clean_name(name1)
        name2_clean = clean_name(name2)
        
        # Try exact match first
        if name1_clean == name2_clean:
            return 1.0
        
        # Try sequence matcher
        base_score = SequenceMatcher(None, name1_clean, name2_clean).ratio()
        
        # Bonus for matching last names
        name1_parts = name1_clean.split()
        name2_parts = name2_clean.split()
        
        if len(name1_parts) >= 2 and len(name2_parts) >= 2:
            if name1_parts[-1] == name2_parts[-1]:  # Same last name
                base_score += 0.1
        
        return min(base_score, 1.0)

    def match_players_by_team(self, espn_depth_data: List[Dict], roster_df: pd.DataFrame) -> Tuple[List[Dict], List[Dict]]:
        """Match ESPN players to database players, filtering by team first"""
        matches = []
        unmatched = []
        
        print("Matching players between ESPN and database (team + name matching)...")
        
        # Group ESPN data by team for efficiency
        espn_by_team = defaultdict(list)
        for player in espn_depth_data:
            espn_by_team[player['db_team_code']].append(player)
        
        print(f"Processing {len(espn_by_team)} teams with ESPN data")
        
        for team_code, espn_players in espn_by_team.items():
            print(f"\nProcessing team {team_code} ({len(espn_players)} ESPN entries)")
            
            # Get roster for this specific team
            team_roster = roster_df[roster_df['teamid'] == team_code]
            
            if team_roster.empty:
                print(f"  Warning: No players found in database for team {team_code}")
                for player in espn_players:
                    unmatched.append({
                        'espn_name': player['player_name'],
                        'team': team_code,
                        'position': player['position'],
                        'depth_rank': player['depth_rank'],
                        'injury_status': player.get('injury_status'),
                        'reason': f'No players found for team {team_code} in database'
                    })
                continue
            
            print(f"  Found {len(team_roster)} players in database for team {team_code}")
            
            team_matches = 0
            team_unmatched = 0
            
            # Match each ESPN player to database players on the same team
            for espn_player in espn_players:
                espn_name = espn_player['player_name']
                
                best_match = None
                best_score = 0.0
                
                # Search within team roster only
                for _, roster_row in team_roster.iterrows():
                    roster_name = roster_row['playername']
                    score = self.similarity_score(espn_name, roster_name)
                    
                    # Require minimum 85% similarity
                    if score > best_score and score >= 0.70:
                        best_score = score
                        best_match = roster_row
                
                if best_match is not None:
                    matches.append({
                        'our_playerid': best_match['playerid'],
                        'our_playername': best_match['playername'],
                        'espn_name': espn_player['player_name'],
                        'teamid': team_code,
                        'position': espn_player['position'],
                        'position_category': self.position_categories.get(espn_player['position'], 'UNKNOWN'),
                        'depth_rank': espn_player['depth_rank'],
                        'injury_status': espn_player.get('injury_status'),
                        'match_confidence': round(best_score, 3),
                        'raw_espn_text': espn_player.get('raw_text', '')
                    })
                    team_matches += 1
                else:
                    unmatched.append({
                        'espn_name': espn_name,
                        'team': team_code,
                        'position': espn_player['position'],
                        'depth_rank': espn_player['depth_rank'],
                        'injury_status': espn_player.get('injury_status'),
                        'reason': f'No name match above 85% threshold within team {team_code}'
                    })
                    team_unmatched += 1
            
            print(f"  Team {team_code} results: {team_matches} matches, {team_unmatched} unmatched")
        
        print(f"\nOVERALL MATCHING RESULTS:")
        print(f"Successfully matched: {len(matches)} players")
        print(f"Could not match: {len(unmatched)} players")
        print(f"Match rate: {len(matches)/(len(matches)+len(unmatched))*100:.1f}%")
        
        return matches, unmatched

    def add_depth_columns_if_missing(self):
        """Add depth chart and injury status columns if they don't exist"""
        conn = self.connect_to_database()
        if not conn:
            return False
        
        try:
            cursor = conn.cursor()
            
            columns_to_add = [
                ('depth_order', 'INTEGER'),
                ('previous_depth_order', 'INTEGER'), 
                ('depth_order_updated', 'TIMESTAMP'),
                ('injury_status', 'VARCHAR(10)')  # Short abbreviations like O, Q, SUSP, IR
            ]
            
            for column_name, column_type in columns_to_add:
                cursor.execute("""
                    SELECT column_name FROM information_schema.columns 
                    WHERE table_schema = 'stats' AND table_name = 'currentseasonroster' 
                    AND column_name = %s
                """, (column_name,))
                
                if not cursor.fetchone():
                    cursor.execute(f"ALTER TABLE stats.currentseasonroster ADD COLUMN {column_name} {column_type}")
                    print(f"Added {column_name} column")
            
            conn.commit()
            cursor.close()
            conn.close()
            return True
            
        except Exception as e:
            print(f"Error adding columns: {e}")
            if conn:
                conn.rollback()
                conn.close()
            return False

    def reset_all_depth_data(self):
        """Reset all depth chart and injury data to NULL for a clean first load"""
        conn = self.connect_to_database()
        if not conn:
            return False
        
        try:
            cursor = conn.cursor()
            
            # Check current state
            cursor.execute("""
                SELECT COUNT(*) as total,
                       COUNT(depth_order) as with_depth,
                       COUNT(previous_depth_order) as with_previous,
                       COUNT(injury_status) as with_injury
                FROM stats.currentseasonroster
            """)
            
            stats = cursor.fetchone()
            print(f"Current Database State:")
            print(f"  Total players: {stats[0]:,}")
            print(f"  With depth_order: {stats[1]:,}")
            print(f"  With previous_depth_order: {stats[2]:,}")
            print(f"  With injury_status: {stats[3]:,}")
            
            if stats[1] == 0 and stats[2] == 0 and stats[3] == 0:
                print("Already clean - no depth or injury data to reset")
                cursor.close()
                conn.close()
                return True
            
            # Confirm reset
            print(f"\nThis will reset ALL depth chart and injury status data to NULL")
            response = input("Continue? (yes/no): ").lower().strip()
            
            if response != 'yes':
                print("Reset cancelled")
                cursor.close()
                conn.close()
                return False
            
            # Reset all depth and injury data
            cursor.execute("""
                UPDATE stats.currentseasonroster 
                SET depth_order = NULL, 
                    previous_depth_order = NULL, 
                    depth_order_updated = NULL,
                    injury_status = NULL
            """)
            
            reset_count = cursor.rowcount
            conn.commit()
            
            print(f"Successfully reset depth and injury data for {reset_count:,} players")
            print("Ready for clean first load!")
            
            cursor.close()
            conn.close()
            return True
            
        except Exception as e:
            print(f"Error resetting data: {e}")
            if conn:
                conn.rollback()
                conn.close()
            return False

    def check_first_load_status(self):
        """Check if this is truly a first load or if data already exists"""
        conn = self.connect_to_database()
        if not conn:
            return
        
        try:
            cursor = conn.cursor()
            
            print("FIRST LOAD VERIFICATION")
            print("=" * 50)
            
            # Check if columns exist
            cursor.execute("""
                SELECT column_name 
                FROM information_schema.columns 
                WHERE table_schema = 'stats' 
                AND table_name = 'currentseasonroster' 
                AND column_name IN ('depth_order', 'previous_depth_order', 'depth_order_updated', 'injury_status')
                ORDER BY column_name
            """)
            
            existing_columns = [row[0] for row in cursor.fetchall()]
            print(f"Existing depth chart columns: {existing_columns}")
            
            if not existing_columns:
                print("This appears to be a true first load - no depth columns exist yet")
                cursor.close()
                conn.close()
                return
            
            # Check existing data
            cursor.execute("""
                SELECT 
                    COUNT(*) as total_players,
                    COUNT(depth_order) as players_with_depth,
                    COUNT(previous_depth_order) as players_with_previous,
                    COUNT(depth_order_updated) as players_with_timestamp,
                    COUNT(injury_status) as players_with_injury_status,
                    MIN(depth_order_updated) as earliest_update,
                    MAX(depth_order_updated) as latest_update
                FROM stats.currentseasonroster
            """)
            
            stats = cursor.fetchone()
            
            print(f"Current Database State:")
            print(f"  Total players: {stats[0]}")
            print(f"  Players with depth_order: {stats[1]}")
            print(f"  Players with previous_depth_order: {stats[2]}")
            print(f"  Players with update timestamps: {stats[3]}")
            print(f"  Players with injury status: {stats[4]}")
            
            if stats[5]:
                print(f"  Earliest update: {stats[5]}")
                print(f"  Latest update: {stats[6]}")
            
            # Determine load type
            if stats[1] == 0:
                print("TRUE FIRST LOAD - No existing depth data")
            elif stats[2] == 0:
                print("SECOND+ LOAD - Has depth data but no previous depth tracking")  
            else:
                print("ONGOING UPDATES - Has both current and previous depth data")
            
            cursor.close()
            conn.close()
            
        except Exception as e:
            print(f"Error checking first load status: {e}")
            if conn:
                conn.close()

    def update_depth_charts(self) -> bool:
        """Main method to update depth chart information"""
        print("Starting ESPN depth chart update process...")
        
        # Check if columns exist (don't create them)
        if not self.add_depth_columns_if_missing():
            return False
        
        # Scrape ESPN data
        espn_data = self.fetch_all_depth_charts()
        if not espn_data:
            print("Failed to fetch ESPN depth chart data")
            return False
        
        # Get database roster
        roster_df = self.get_current_roster()
        if roster_df.empty:
            print("Failed to fetch roster data")
            return False
        
        # Match players (team + name based)
        matches, unmatched = self.match_players_by_team(espn_data, roster_df)
        
        if not matches:
            print("No player matches found")
            return False
        
        # Group matches by player to handle multiple positions correctly
        player_positions = defaultdict(list)
        
        for match in matches:
            player_id = match['our_playerid']
            player_positions[player_id].append(match)
        
        print(f"Processing {len(player_positions)} unique players with {len(matches)} total positions")
        
        # Show multi-position examples
        multi_position_players = {pid: positions for pid, positions in player_positions.items() if len(positions) > 1}
        if multi_position_players:
            print(f"Found {len(multi_position_players)} players with multiple positions:")
            for pid, positions in list(multi_position_players.items())[:5]:  # Show first 5
                player_name = positions[0]['our_playername']
                position_list = [f"{p['position']} (depth {p['depth_rank']})" for p in positions]
                print(f"  {player_name}: {', '.join(position_list)}")
            if len(multi_position_players) > 5:
                print(f"  ... and {len(multi_position_players) - 5} more")
        
        # Update database
        conn = self.connect_to_database()
        if not conn:
            return False
        
        try:
            cursor = conn.cursor()
            
            updates = 0
            actual_depth_changes = 0
            injury_status_updates = 0
            depth_change_details = []
            injury_change_details = []
            
            # Process each unique player
            for player_id, positions in player_positions.items():
                
                # For players with multiple positions, choose the primary one
                # Priority: Offense > Defense > Special Teams, then by lowest depth_rank
                primary_position = min(positions, key=lambda x: (
                    0 if x['position_category'] == 'OFF' else 1 if x['position_category'] == 'DEF' else 2,
                    x['depth_rank']
                ))

                # Prefer a non-null injury status if the chosen one has None
                if not primary_position.get('injury_status'):
                    with_status = [p for p in positions if p.get('injury_status')]
                    if with_status:
                        primary_position = min(with_status, key=lambda x: (
                            0 if x['position_category'] == 'OFF' else 1 if x['position_category'] == 'DEF' else 2,
                            x['depth_rank']
                        ))
                                
                # Get current depth and injury status for this player
                cursor.execute("""
                    SELECT depth_order, previous_depth_order, injury_status
                    FROM stats.currentseasonroster 
                    WHERE playerid = %s
                """, (player_id,))
                
                current_data = cursor.fetchone()
                current_depth = current_data[0] if current_data else None
                current_injury_status = current_data[2] if current_data and len(current_data) > 2 else None
                
                new_depth = primary_position['depth_rank']
                new_injury_status = primary_position.get('injury_status')
                
                # Determine if we need to update - similar to your injury updater approach
                depth_changed = current_depth != new_depth
                injury_changed = current_injury_status != new_injury_status
                is_first_time = current_depth is None
                
                # Track changes for reporting (similar to your injury updater)
                if depth_changed and not is_first_time:
                    direction = "promoted" if new_depth < current_depth else "demoted"
                    depth_change_details.append({
                        'name': primary_position['our_playername'],
                        'team': primary_position['teamid'],
                        'position': primary_position['position'],
                        'old_depth': current_depth,
                        'new_depth': new_depth,
                        'direction': direction,
                        'match_confidence': primary_position['match_confidence']
                    })
                
                if injury_changed:
                    injury_change_details.append({
                        'name': primary_position['our_playername'],
                        'team': primary_position['teamid'],
                        'old_injury': current_injury_status or 'HEALTHY',
                        'new_injury': new_injury_status or 'HEALTHY',
                        'match_confidence': primary_position['match_confidence']
                    })
                
                # Update database - similar logic to your injury updater
                if is_first_time:
                    # First time setting depth and injury status
                    cursor.execute("""
                        UPDATE stats.currentseasonroster 
                        SET depth_order = %s,
                            injury_status = COALESCE(%s, injury_status),
                            depth_order_updated = CURRENT_TIMESTAMP
                        WHERE playerid = %s
                    """, (new_depth, new_injury_status, player_id))
                    
                    if cursor.rowcount > 0:
                        updates += 1
                
                elif depth_changed or injury_changed:
                    # Update with changes - track previous depth like your system
                    if depth_changed:
                        cursor.execute("""
                            UPDATE stats.currentseasonroster 
                            SET previous_depth_order = %s,
                                depth_order = %s,
                                injury_status = COALESCE(%s, injury_status),
                                depth_order_updated = CURRENT_TIMESTAMP
                            WHERE playerid = %s
                        """, (current_depth, new_depth, new_injury_status, player_id))
                    else:
                        # Only injury status changed
                        cursor.execute("""
                            UPDATE stats.currentseasonroster 
                            SET injury_status = COALESCE(%s, injury_status),
                                depth_order_updated = CURRENT_TIMESTAMP
                            WHERE playerid = %s
                        """, (new_injury_status, player_id))

                    if cursor.rowcount > 0:
                        updates += 1
                        if depth_changed:
                            actual_depth_changes += 1
                        elif injury_changed:
                            injury_status_updates += 1
                                
            conn.commit()
            
            print(f"Successfully processed {len(player_positions)} unique players")
            print(f"{updates} players had data updated")
            print(f"{actual_depth_changes} players had depth order changes")
            print(f"{injury_status_updates} players had only injury status updates")
            
            # Show depth changes (similar to your injury updater format)
            if depth_change_details:
                print(f"\nDEPTH ORDER CHANGES:")
                for change in depth_change_details[:10]:  # Show first 10
                    print(f"  {change['name']} ({change['team']} {change['position']}): "
                          f"{change['old_depth']} -> {change['new_depth']} ({change['direction']}) "
                          f"[confidence: {change['match_confidence']}]")
                
                if len(depth_change_details) > 10:
                    print(f"  ... and {len(depth_change_details) - 10} more depth changes")
            
            # Show injury status changes (similar to your injury updater format)
            if injury_change_details:
                print(f"\nINJURY STATUS CHANGES:")
                for change in injury_change_details[:10]:  # Show first 10
                    print(f"  {change['name']} ({change['team']}): "
                          f"{change['old_injury']} -> {change['new_injury']} "
                          f"[confidence: {change['match_confidence']}]")
                
                if len(injury_change_details) > 10:
                    print(f"  ... and {len(injury_change_details) - 10} more injury changes")
            
            # Show sample matches with primary position selection
            print(f"\nSample matches (showing primary position selection):")
            sample_players = list(player_positions.items())[:5]
            for i, (player_id, positions) in enumerate(sample_players):
                primary = min(positions, key=lambda x: (
                    0 if x['position_category'] == 'OFF' else 1 if x['position_category'] == 'DEF' else 2,
                    x['depth_rank']
                ))
                
                position_count = len(positions)
                if position_count > 1:
                    all_positions = [f"{p['position']} (depth {p['depth_rank']})" for p in positions]
                    position_detail = f"Primary: {primary['position']} from [{', '.join(all_positions)}]"
                else:
                    position_detail = f"{primary['position']}, Depth: {primary['depth_rank']}"
                
                injury_note = f" [{primary.get('injury_status', 'HEALTHY')}]" if primary.get('injury_status') else ""
                
                print(f"  {i+1}. {primary['our_playername']} -> {primary['espn_name']} "
                      f"({primary['teamid']}, {position_detail}, "
                      f"Confidence: {primary['match_confidence']}){injury_note}")
            
            # Show unmatched summary by team
            if unmatched:
                print(f"\nUnmatched Summary by Team:")
                unmatched_by_team = defaultdict(int)
                for player in unmatched:
                    unmatched_by_team[player['team']] += 1
                
                for team, count in sorted(unmatched_by_team.items()):
                    print(f"  {team}: {count} unmatched players")
                
                print(f"\nFirst 10 unmatched players:")
                for i, player in enumerate(unmatched[:10]):
                    injury_note = f" [{player.get('injury_status')}]" if player.get('injury_status') else ""
                    print(f"  {i+1}. {player['espn_name']} ({player['team']} {player['position']}, Depth {player['depth_rank']}){injury_note}")
            
            cursor.close()
            conn.close()
            return True
            
        except Exception as e:
            print(f"Error updating database: {e}")
            if conn:
                conn.rollback()
                conn.close()
            return False

    def show_depth_chart_summary(self):
        """Show summary of depth chart data"""
        conn = self.connect_to_database()
        if not conn:
            return
        
        try:
            cursor = conn.cursor()
            
            # Summary statistics
            cursor.execute("""
                SELECT 
                    COUNT(*) as total_players,
                    COUNT(depth_order) as players_with_depth,
                    COUNT(CASE WHEN depth_order = 1 THEN 1 END) as starters,
                    COUNT(CASE WHEN previous_depth_order IS NOT NULL AND depth_order != previous_depth_order THEN 1 END) as depth_changes,
                    COUNT(injury_status) as players_with_injury_status,
                    COUNT(CASE WHEN injury_status IS NOT NULL AND injury_status != '' THEN 1 END) as injured_players
                FROM stats.currentseasonroster
            """)
            
            stats = cursor.fetchone()
            print(f"\nDepth Chart Summary:")
            print(f"  Total Players: {stats[0]:,}")
            print(f"  Players with Depth Data: {stats[1]:,}")
            print(f"  Starting Position Players: {stats[2]:,}")
            print(f"  Players with Depth Changes: {stats[3]:,}")
            print(f"  Players with Injury Status Data: {stats[4]:,}")
            print(f"  Currently Injured Players: {stats[5]:,}")
            
            # Show depth distribution
            cursor.execute("""
                SELECT depth_order, COUNT(*) as player_count
                FROM stats.currentseasonroster 
                WHERE depth_order IS NOT NULL
                GROUP BY depth_order
                ORDER BY depth_order
                LIMIT 5
            """)
            
            depth_dist = cursor.fetchall()
            if depth_dist:
                print(f"\nDepth Order Distribution:")
                for depth, count in depth_dist:
                    print(f"  Depth {depth}: {count:,} players")
            
            # Show injury status distribution
            cursor.execute("""
                SELECT injury_status, COUNT(*) as player_count
                FROM stats.currentseasonroster 
                WHERE injury_status IS NOT NULL AND injury_status != ''
                GROUP BY injury_status
                ORDER BY player_count DESC
            """)
            
            injury_dist = cursor.fetchall()
            if injury_dist:
                print(f"\nInjury Status Distribution:")
                for status, count in injury_dist:
                    print(f"  {status}: {count:,} players")
            
            # Show sample starters by team
            cursor.execute("""
                SELECT teamid, COUNT(*) as starters
                FROM stats.currentseasonroster 
                WHERE depth_order = 1
                GROUP BY teamid
                ORDER BY starters DESC
                LIMIT 10
            """)
            
            starters_by_team = cursor.fetchall()
            if starters_by_team:
                print(f"\nStarters by Team (top 10):")
                for team, count in starters_by_team:
                    print(f"  {team}: {count} starters")
            
            cursor.close()
            conn.close()
            
        except Exception as e:
            print(f"Error retrieving summary: {e}")
            if conn:
                conn.close()

    def export_depth_chart_data(self, filename: str = "espn_depth_charts.csv"):
        """Export current depth chart data to CSV"""
        conn = self.connect_to_database()
        if not conn:
            return False
        
        try:
            query = """
            SELECT playerid, playername, teamid, position, depth_order, previous_depth_order, 
                   injury_status, depth_order_updated
            FROM stats.currentseasonroster 
            WHERE depth_order IS NOT NULL
            ORDER BY teamid, depth_order, playername
            """
            
            df = pd.read_sql_query(query, conn)
            df.to_csv(filename, index=False)
            
            print(f"Exported {len(df)} depth chart records to {filename}")
            conn.close()
            return True
            
        except Exception as e:
            print(f"Error exporting data: {e}")
            if conn:
                conn.close()
            return False

    def test_single_team_scrape(self, team_code: str = 'KC'):
        """Test scraping for a single team"""
        print(f"Testing ESPN scrape for {team_code}")
        
        if team_code not in self.team_mapping:
            print(f"Invalid team code. Valid codes: {list(self.team_mapping.keys())}")
            return
        
        team_data = self.scrape_team_depth_chart(team_code)
        
        if team_data:
            print(f"\nSuccessfully scraped {len(team_data)} entries for {team_code}")
            print(f"\nSample data:")
            for i, entry in enumerate(team_data[:10]):
                injury_note = f" [{entry['injury_status']}]" if entry.get('injury_status') else ""
                print(f"  {i+1}. {entry['player_name']} - {entry['position']} (Depth {entry['depth_rank']}){injury_note}")
                if entry.get('raw_text'):
                    print(f"      Raw: '{entry['raw_text']}'")
        else:
            print(f"Failed to scrape data for {team_code}")
        
        # Also test Buffalo specifically to debug the issue
        if team_code != 'BUF':
            print(f"\n" + "="*50)
            print("TESTING BUFFALO (BUF) FOR DEBUGGING:")
            print("="*50)
            buf_data = self.scrape_team_depth_chart('BUF')
            if buf_data:
                print(f"Buffalo scrape successful: {len(buf_data)} entries")
            else:
                print("Buffalo scrape failed - this explains why no Bills were updated")

    def show_injury_report(self):
        """Show current injury report"""
        conn = self.connect_to_database()
        if not conn:
            return
        
        try:
            cursor = conn.cursor()
            
            print(f"\nCURRENT INJURY REPORT")
            print("=" * 50)
            
            # Get injured players by team - order by severity like your injury updater
            cursor.execute("""
                SELECT teamid, playername, position, injury_status, depth_order
                FROM stats.currentseasonroster 
                WHERE injury_status IS NOT NULL 
                AND injury_status != ''
                ORDER BY teamid, 
                         CASE injury_status
                             WHEN 'O' THEN 1      -- OUT (most severe)
                             WHEN 'IR' THEN 2     -- Injured Reserve
                             WHEN 'SUSP' THEN 3   -- Suspended
                             WHEN 'Q' THEN 4      -- Questionable (least severe)
                             WHEN 'PUP' THEN 5
                             WHEN 'NFI' THEN 6
                             ELSE 7
                         END,
                         depth_order
            """)
            
            injured_players = cursor.fetchall()
            
            if not injured_players:
                print("No injured players found")
                cursor.close()
                conn.close()
                return
            
            current_team = None
            team_count = 0
            
            for team, name, pos, status, depth in injured_players:
                if team != current_team:
                    if current_team:
                        print()  # Blank line between teams
                    current_team = team
                    team_count = 0
                    print(f"\n{team}:")
                
                team_count += 1
                depth_note = f" (Depth {depth})" if depth else ""
                print(f"  {name} - {pos}{depth_note} - {status}")
            
            # Summary by injury type
            cursor.execute("""
                SELECT injury_status, COUNT(*) as count
                FROM stats.currentseasonroster 
                WHERE injury_status IS NOT NULL 
                AND injury_status != ''
                GROUP BY injury_status
                ORDER BY count DESC
            """)
            
            summary = cursor.fetchall()
            print(f"\nINJURY SUMMARY:")
            for status, count in summary:
                print(f"  {status}: {count} players")
            
            cursor.close()
            conn.close()
            
        except Exception as e:
            print(f"Error retrieving injury report: {e}")
            if conn:
                conn.close()

    def analyze_unmatched_players(self, limit: int = 20):
        """Analyze why players aren't matching"""
        print("Analyzing unmatched players...")
        
        # Get fresh data
        espn_data = self.fetch_all_depth_charts()
        if not espn_data:
            return
        
        roster_df = self.get_current_roster()
        if roster_df.empty:
            return
        
        matches, unmatched = self.match_players_by_team(espn_data, roster_df)
        
        print(f"\nUnmatched Analysis (showing first {limit}):")
        print("-" * 80)
        
        for i, player in enumerate(unmatched[:limit]):
            team = player['team']
            espn_name = player['espn_name']
            
            # Show what players exist on this team in the database
            team_roster = roster_df[roster_df['teamid'] == team]['playername'].tolist()
            
            print(f"{i+1}. ESPN: '{espn_name}' ({team} {player['position']})")
            print(f"   Reason: {player['reason']}")
            
            if team_roster:
                # Show top 3 closest names
                similarities = [(name, self.similarity_score(espn_name, name)) for name in team_roster]
                similarities.sort(key=lambda x: x[1], reverse=True)
                
                print(f"   Closest DB names:")
                for name, score in similarities[:3]:
                    print(f"     - '{name}' (similarity: {score:.3f})")
            else:
                print(f"   No players found in DB for team {team}")
            print()

# Usage
if __name__ == "__main__":
    updater = ESPNDepthUpdater()
    
    print("=" * 60)
    print("ESPN DEPTH CHART UPDATER")
    print("=" * 60)
    
    # Check current status
    updater.check_first_load_status()
    
    # Ask user what they want to do
    print(f"\nWhat would you like to do?")
    print("1. Run full ESPN depth chart update")
    print("2. Reset all data and run fresh update")
    print("3. Just reset data")
    print("4. Show current summary")
    print("5. Export current data to CSV")
    print("6. Test single team scrape (KC)")
    print("7. Analyze unmatched players")
    print("8. Show current injury report")
    
    choice = input("\nEnter choice (1-8): ").strip()
    
    if choice == "1":
        print(f"\nRunning ESPN depth chart update...")
        success = updater.update_depth_charts()
        if success:
            print(f"\nUpdate completed!")
            updater.show_depth_chart_summary()
        else:
            print(f"\nUpdate failed")
    
    elif choice == "2":
        print(f"\nResetting data and running fresh update...")
        if updater.reset_all_depth_data():
            success = updater.update_depth_charts()
            if success:
                print(f"\nFresh update completed!")
                updater.show_depth_chart_summary()
            else:
                print(f"\nUpdate failed")
        else:
            print(f"\nReset failed")
    
    elif choice == "3":
        print(f"\nResetting all depth data...")
        if updater.reset_all_depth_data():
            print(f"\nReset completed!")
        else:
            print(f"\nReset failed")
    
    elif choice == "4":
        print(f"\nCurrent depth chart summary:")
        updater.show_depth_chart_summary()
    
    elif choice == "5":
        print(f"\nExporting current data...")
        if updater.export_depth_chart_data():
            print("Export completed!")
        else:
            print("Export failed")
    
    elif choice == "6":
        print(f"\nTesting single team scrape...")
        updater.test_single_team_scrape('KC')
    
    elif choice == "7":
        print(f"\nAnalyzing unmatched players...")
        updater.analyze_unmatched_players()
    
    elif choice == "8":
        print(f"\nCurrent injury report:")
        updater.show_injury_report()
    
    else:
        print(f"\nInvalid choice")