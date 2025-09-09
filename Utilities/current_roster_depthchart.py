import nfl_data_py as nfl
import pandas as pd
import psycopg2
from typing import Dict, List, Optional
import time
from datetime import datetime
from difflib import SequenceMatcher
from collections import defaultdict

class NFLDataPyDepthUpdater:
    def __init__(self):
        # Database connection parameters
        self.DB_PARAMS = {
            "host": "db.dznwitnvhigmzjagvavn.supabase.co",
            "database": "postgres",
            "user": "postgres",
            "password": "Football1!",
            "port": 5432
        }
        
        # Team mapping from nfl-data-py to your database format
        self.team_mapping = {
            'KC': 'KAN', 'NE': 'NWE', 'GB': 'GNB', 'SF': 'SFO', 
            'NO': 'NOR', 'TB': 'TAM', 'LA': 'LAR', 'LV': 'LVR',
            'ARI': 'ARI', 'ATL': 'ATL', 'BAL': 'BAL', 'BUF': 'BUF',
            'CAR': 'CAR', 'CHI': 'CHI', 'CIN': 'CIN', 'CLE': 'CLE',
            'DAL': 'DAL', 'DEN': 'DEN', 'DET': 'DET', 'HOU': 'HOU',
            'IND': 'IND', 'JAX': 'JAX', 'LAC': 'LAC', 'MIA': 'MIA',
            'MIN': 'MIN', 'NYG': 'NYG', 'NYJ': 'NYJ', 'PHI': 'PHI',
            'PIT': 'PIT', 'SEA': 'SEA', 'TEN': 'TEN', 'WAS': 'WAS'
        }
        
        # Position categories for priority sorting
        self.position_categories = {
            # Offense (highest priority)
            'QB': 'OFF', 'RB': 'OFF', 'WR': 'OFF', 'TE': 'OFF', 
            'C': 'OFF', 'LG': 'OFF', 'RG': 'OFF', 'LT': 'OFF', 'RT': 'OFF',
            'H': 'OFF', 'FB': 'OFF',
            
            # Defense (medium priority)
            'LDE': 'DEF', 'RDE': 'DEF', 'LDT': 'DEF', 'RDT': 'DEF', 'NT': 'DEF',
            'MLB': 'DEF', 'WLB': 'DEF', 'SLB': 'DEF', 'LILB': 'DEF', 'RILB': 'DEF',
            'LCB': 'DEF', 'RCB': 'DEF', 'NB': 'DEF', 'FS': 'DEF', 'SS': 'DEF',
            
            # Special Teams (lowest priority)
            'K': 'ST', 'P': 'ST', 'LS': 'ST', 'KR': 'ST', 'PR': 'ST'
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

    def fetch_depth_charts_from_nfl_data_py(self) -> pd.DataFrame:
        """Fetch depth chart data from nfl-data-py"""
        try:
            print("Fetching depth charts from nfl-data-py...")
            
            # Get depth chart data for current season
            depth_charts = nfl.import_depth_charts([2025])
            
            if depth_charts.empty:
                print("No depth chart data available")
                return pd.DataFrame()
            
            print(f"Raw data: {len(depth_charts)} records")
            
            # Clean duplicate records
            depth_clean = depth_charts.drop_duplicates(
                subset=['team', 'player_name', 'pos_abb', 'pos_rank']
            ).copy()
            
            print(f"After deduplication: {len(depth_clean)} records")
            
            # Map team codes to your database format
            depth_clean['db_team_code'] = depth_clean['team'].map(self.team_mapping)
            
            # Filter out unmapped teams
            unmapped = depth_clean[depth_clean['db_team_code'].isna()]
            if not unmapped.empty:
                print(f"Warning: {len(unmapped)} records with unmapped teams: {unmapped['team'].unique()}")
            
            depth_final = depth_clean.dropna(subset=['db_team_code']).copy()
            print(f"Final dataset: {len(depth_final)} records for {len(depth_final['db_team_code'].unique())} teams")
            
            return depth_final
            
        except Exception as e:
            print(f"Error fetching depth chart data: {e}")
            return pd.DataFrame()

    def get_current_roster(self) -> pd.DataFrame:
        """Get current roster from database"""
        conn = self.connect_to_database()
        if not conn:
            return pd.DataFrame()
        
        try:
            query = """
            SELECT playerid, playername, teamid, position 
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
                   .replace(' jr.', '').replace(' sr.', '')
                   .replace(' iii', '').replace(' ii', '')
                   .replace('.', '').strip())
        
        name1_clean = clean_name(name1)
        name2_clean = clean_name(name2)
        
        return SequenceMatcher(None, name1_clean, name2_clean).ratio()

    def match_players(self, depth_df: pd.DataFrame, roster_df: pd.DataFrame) -> tuple:
        """Match nfl-data-py players to database players"""
        matches = []
        unmatched = []
        
        print("Matching players between nfl-data-py and database...")
        
        for idx, depth_row in depth_df.iterrows():
            depth_name = depth_row['player_name']
            depth_team = depth_row['db_team_code']
            
            # Filter roster to same team
            team_roster = roster_df[roster_df['teamid'] == depth_team]
            
            if team_roster.empty:
                unmatched.append({
                    'nfl_data_py_name': depth_name,
                    'team': depth_team,
                    'position': depth_row['pos_abb'],
                    'reason': 'No players found for team in roster'
                })
                continue
            
            best_match = None
            best_score = 0.0
            
            for _, roster_row in team_roster.iterrows():
                roster_name = roster_row['playername']
                score = self.similarity_score(depth_name, roster_name)
                
                # Require minimum 85% similarity
                if score > best_score and score >= 0.85:
                    best_score = score
                    best_match = roster_row
            
            if best_match is not None:
                matches.append({
                    'our_playerid': best_match['playerid'],
                    'our_playername': best_match['playername'],
                    'nfl_data_py_name': depth_row['player_name'],
                    'teamid': depth_team,
                    'position': depth_row['pos_abb'],
                    'position_category': self.position_categories.get(depth_row['pos_abb'], 'UNKNOWN'),
                    'depth_rank': depth_row['pos_rank'],
                    'match_confidence': round(best_score, 3),
                    'last_updated': depth_row.get('dt', datetime.now().isoformat())
                })
            else:
                unmatched.append({
                    'nfl_data_py_name': depth_name,
                    'team': depth_team,
                    'position': depth_row['pos_abb'],
                    'reason': 'No name match above 85% threshold'
                })
        
        print(f"Successfully matched {len(matches)} players")
        print(f"Could not match {len(unmatched)} players")
        
        return matches, unmatched

    def add_depth_columns_if_missing(self):
        """Add depth chart columns if they don't exist"""
        conn = self.connect_to_database()
        if not conn:
            return False
        
        try:
            cursor = conn.cursor()
            
            columns_to_add = [
                ('depth_order', 'INTEGER'),
                ('previous_depth_order', 'INTEGER'), 
                ('depth_order_updated', 'TIMESTAMP')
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
        """Reset all depth chart data to NULL for a clean first load"""
        conn = self.connect_to_database()
        if not conn:
            return False
        
        try:
            cursor = conn.cursor()
            
            # Check current state
            cursor.execute("""
                SELECT COUNT(*) as total,
                       COUNT(depth_order) as with_depth,
                       COUNT(previous_depth_order) as with_previous
                FROM stats.currentseasonroster
            """)
            
            stats = cursor.fetchone()
            print(f"Current Database State:")
            print(f"  Total players: {stats[0]:,}")
            print(f"  With depth_order: {stats[1]:,}")
            print(f"  With previous_depth_order: {stats[2]:,}")
            
            if stats[1] == 0 and stats[2] == 0:
                print("Already clean - no depth data to reset")
                cursor.close()
                conn.close()
                return True
            
            # Confirm reset
            print(f"\nThis will reset ALL depth chart data to NULL")
            response = input("Continue? (yes/no): ").lower().strip()
            
            if response != 'yes':
                print("Reset cancelled")
                cursor.close()
                conn.close()
                return False
            
            # Reset all depth data
            cursor.execute("""
                UPDATE stats.currentseasonroster 
                SET depth_order = NULL, 
                    previous_depth_order = NULL, 
                    depth_order_updated = NULL
            """)
            
            reset_count = cursor.rowcount
            conn.commit()
            
            print(f"Successfully reset depth data for {reset_count:,} players")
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
                AND column_name IN ('depth_order', 'previous_depth_order', 'depth_order_updated')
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
            
            if stats[4]:
                print(f"  Earliest update: {stats[4]}")
                print(f"  Latest update: {stats[5]}")
            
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
        print("Starting depth chart update process...")
        
        # Add columns if needed
        if not self.add_depth_columns_if_missing():
            return False
        
        # Fetch data
        depth_df = self.fetch_depth_charts_from_nfl_data_py()
        if depth_df.empty:
            print("Failed to fetch depth chart data")
            return False
        
        roster_df = self.get_current_roster()
        if roster_df.empty:
            print("Failed to fetch roster data")
            return False
        
        # Match players
        matches, unmatched = self.match_players(depth_df, roster_df)
        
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
            actual_changes = 0
            change_details = []
            
            # Process each unique player
            for player_id, positions in player_positions.items():
                
                # For players with multiple positions, choose the primary one
                # Priority: Offense > Defense > Special Teams, then by lowest depth_rank
                primary_position = min(positions, key=lambda x: (
                    0 if x['position_category'] == 'OFF' else 1 if x['position_category'] == 'DEF' else 2,
                    x['depth_rank']
                ))
                
                # Get current depth for this player
                cursor.execute("""
                    SELECT depth_order, previous_depth_order 
                    FROM stats.currentseasonroster 
                    WHERE playerid = %s
                """, (player_id,))
                
                current_data = cursor.fetchone()
                current_depth = current_data[0] if current_data else None
                
                new_depth = primary_position['depth_rank']
                
                # Only update if there's actually a change OR it's the first time setting
                if current_depth is None:
                    # First time setting depth
                    cursor.execute("""
                        UPDATE stats.currentseasonroster 
                        SET depth_order = %s,
                            depth_order_updated = CURRENT_TIMESTAMP
                        WHERE playerid = %s
                    """, (new_depth, player_id))
                    
                    if cursor.rowcount > 0:
                        updates += 1
                
                elif current_depth != new_depth:
                    # Actual depth change
                    cursor.execute("""
                        UPDATE stats.currentseasonroster 
                        SET previous_depth_order = %s,
                            depth_order = %s,
                            depth_order_updated = CURRENT_TIMESTAMP
                        WHERE playerid = %s
                    """, (current_depth, new_depth, player_id))
                    
                    if cursor.rowcount > 0:
                        updates += 1
                        actual_changes += 1
                        
                        direction = "promoted" if new_depth < current_depth else "demoted"
                        change_details.append({
                            'name': primary_position['our_playername'],
                            'team': primary_position['teamid'],
                            'position': primary_position['position'],
                            'old_depth': current_depth,
                            'new_depth': new_depth,
                            'direction': direction,
                            'position_count': len(positions)
                        })
            
            conn.commit()
            
            print(f"Successfully processed {len(player_positions)} unique players")
            print(f"{updates} players had depth data updated")
            print(f"{actual_changes} players had actual depth changes")
            
            # Show changes
            if change_details:
                print(f"\nDepth Changes:")
                for change in change_details[:10]:  # Show first 10
                    multi_pos_note = f" (plays {change['position_count']} positions)" if change['position_count'] > 1 else ""
                    print(f"  {change['name']} ({change['team']} {change['position']}): "
                          f"{change['old_depth']} -> {change['new_depth']} ({change['direction']}){multi_pos_note}")
                
                if len(change_details) > 10:
                    print(f"  ... and {len(change_details) - 10} more changes")
            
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
                
                print(f"  {i+1}. {primary['our_playername']} -> {primary['nfl_data_py_name']} "
                      f"({primary['teamid']}, {position_detail}, "
                      f"Confidence: {primary['match_confidence']})")
            
            # Show unmatched
            if unmatched:
                print(f"\nUnmatched players (first 10):")
                for i, player in enumerate(unmatched[:10]):
                    print(f"  {i+1}. {player['nfl_data_py_name']} ({player['team']} {player['position']}) - "
                          f"{player['reason']}")
            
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
                    COUNT(CASE WHEN previous_depth_order IS NOT NULL AND depth_order != previous_depth_order THEN 1 END) as depth_changes
                FROM stats.currentseasonroster
            """)
            
            stats = cursor.fetchone()
            print(f"\nDepth Chart Summary:")
            print(f"  Total Players: {stats[0]:,}")
            print(f"  Players with Depth Data: {stats[1]:,}")
            print(f"  Starting Position Players: {stats[2]:,}")
            print(f"  Players with Depth Changes: {stats[3]:,}")
            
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

    def export_depth_chart_data(self, filename: str = "current_depth_charts.csv"):
        """Export current depth chart data to CSV"""
        conn = self.connect_to_database()
        if not conn:
            return False
        
        try:
            query = """
            SELECT playerid, playername, teamid, position, depth_order, previous_depth_order, depth_order_updated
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

# Usage
if __name__ == "__main__":
    updater = NFLDataPyDepthUpdater()
    
    print("=" * 60)
    print("NFL DEPTH CHART UPDATER - NFL-DATA-PY VERSION")
    print("=" * 60)
    
    # Check current status
    updater.check_first_load_status()
    
    # Ask user what they want to do
    print(f"\nWhat would you like to do?")
    print("1. Run depth chart update")
    print("2. Reset all data and run fresh update")
    print("3. Just reset data")
    print("4. Show current summary")
    print("5. Export current data to CSV")
    
    choice = input("\nEnter choice (1-5): ").strip()
    
    if choice == "1":
        print(f"\nRunning depth chart update...")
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
    
    else:
        print(f"\nInvalid choice")