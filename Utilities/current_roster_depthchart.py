import requests
import pandas as pd
import psycopg2
from typing import Dict, List
import time
from difflib import SequenceMatcher
from collections import defaultdict

class NFLDepthChartUpdater:
    def __init__(self):
        # Database connection parameters
        self.DB_PARAMS = {
            "host": "db.dznwitnvhigmzjagvavn.supabase.co",
            "database": "postgres",
            "user": "postgres",
            "password": "Football1!",
            "port": 5432
        }
        
        # SportsDataIO API configuration
        self.API_KEY = "69c2e9d1866745c6a493fb2c255c51bf"
        self.API_URL = f"https://api.sportsdata.io/v3/nfl/scores/json/DepthChartsAll?key={self.API_KEY}"
        
        # SportsDataIO TeamID mapping (based on your verified data)
        self.teamid_mapping = {
            1: 'ARI',   # Arizona Cardinals
            2: 'ATL',   # Atlanta Falcons  
            3: 'BAL',   # Baltimore Ravens
            4: 'BUF',   # Buffalo Bills
            5: 'CAR',   # Carolina Panthers
            6: 'CHI',   # Chicago Bears
            7: 'CIN',   # Cincinnati Bengals
            8: 'CLE',   # Cleveland Browns
            9: 'DAL',   # Dallas Cowboys
            10: 'DEN',  # Denver Broncos
            11: 'DET',  # Detroit Lions
            12: 'GNB',  # Green Bay Packers
            13: 'HOU',  # Houston Texans
            15: 'JAX',  # Jacksonville Jaguars
            16: 'KAN',  # Kansas City Chiefs
            19: 'MIA',  # Miami Dolphins
            20: 'MIN',  # Minnesota Vikings
            21: 'NWE',  # New England Patriots
            22: 'NOR',  # New Orleans Saints
            23: 'NYG',  # New York Giants
            24: 'NYJ',  # New York Jets
            25: 'LVR',  # Las Vegas Raiders
            26: 'PHI',  # Philadelphia Eagles
            28: 'PIT',  # Pittsburgh Steelers
            29: 'LAC',  # Los Angeles Chargers
            30: 'IND',  # Indianapolis Colts
            31: 'SFO',  # San Francisco 49ers
            32: 'LAR',  # Los Angeles Rams
            33: 'TAM',  # Tampa Bay Buccaneers
            34: 'TEN',  # Tennessee Titans
            35: 'WAS'   # Washington Commanders
        }

    def connect_to_database(self):
        """Establish connection to PostgreSQL database"""
        try:
            conn = psycopg2.connect(**self.DB_PARAMS)
            print("✓ Successfully connected to database")
            return conn
        except Exception as e:
            print(f"✗ Error connecting to database: {e}")
            return None

    def fetch_depth_charts_from_api(self) -> pd.DataFrame:
        """Fetch depth chart data from SportsDataIO API"""
        try:
            print("🔍 Fetching depth charts from SportsDataIO API...")
            response = requests.get(self.API_URL, timeout=30)
            response.raise_for_status()
            
            teams_data = response.json()
            depth_records = []
            
            print(f"📊 Processing depth chart data for {len(teams_data)} teams...")
            
            # Process each team's depth chart data
            for team_data in teams_data:
                team_id = team_data.get('TeamID', 0)
                our_team = self.teamid_mapping.get(team_id, 'UNKNOWN')
                
                # Process all position groups (Offense, Defense, SpecialTeams)
                for position_group in ['Offense', 'Defense', 'SpecialTeams']:
                    players_in_group = team_data.get(position_group, [])
                    
                    for player_entry in players_in_group:
                        depth_records.append({
                            'sportsdata_team_id': team_id,
                            'our_team': our_team,
                            'sportsdata_player_id': player_entry.get('PlayerID', ''),
                            'player_name': player_entry.get('Name', ''),
                            'position_category': player_entry.get('PositionCategory', ''),
                            'position': player_entry.get('Position', ''),
                            'depth_order': player_entry.get('DepthOrder', 0),
                            'updated': player_entry.get('Updated', ''),
                            'depth_chart_id': player_entry.get('DepthChartID', '')
                        })
            
            if depth_records:
                df = pd.DataFrame(depth_records)
                print(f"✓ Successfully processed {len(depth_records)} player depth chart entries")
                print(f"✓ Teams covered: {df['our_team'].nunique()}")
                
                # Show sample breakdown
                position_counts = df['position_category'].value_counts()
                print(f"✓ Position breakdown: OFF: {position_counts.get('OFF', 0)}, DEF: {position_counts.get('DEF', 0)}, ST: {position_counts.get('ST', 0)}")
                
                return df
            else:
                print("✗ No depth chart data found")
                return pd.DataFrame()
                
        except Exception as e:
            print(f"✗ Error fetching depth chart data: {e}")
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
            print(f"✓ Retrieved {len(df)} players from current roster")
            
            # Show team breakdown
            team_counts = df['teamid'].value_counts().head(10)
            print(f"✓ Top teams in roster: {dict(team_counts)}")
            
            return df
            
        except Exception as e:
            print(f"✗ Error retrieving roster: {e}")
            if conn:
                conn.close()
            return pd.DataFrame()

    def similarity_score(self, name1: str, name2: str) -> float:
        """Calculate similarity between two names"""
        if not name1 or not name2:
            return 0.0
        
        # Clean names: remove common suffixes, convert to lowercase
        name1_clean = name1.lower().replace(' jr.', '').replace(' sr.', '').replace(' iii', '').replace(' ii', '').strip()
        name2_clean = name2.lower().replace(' jr.', '').replace(' sr.', '').replace(' iii', '').replace(' ii', '').strip()
        
        return SequenceMatcher(None, name1_clean, name2_clean).ratio()

    def match_players(self, depth_df: pd.DataFrame, roster_df: pd.DataFrame) -> tuple:
        """Match SportsDataIO players to PFR players using name similarity and team"""
        matches = []
        unmatched = []
        
        print("🔄 Matching players between APIs...")
        
        for idx, depth_row in depth_df.iterrows():
            depth_name = depth_row['player_name']
            depth_team = depth_row['our_team']
            
            if depth_team == 'UNKNOWN':
                unmatched.append({
                    'sportsdata_playername': depth_name,
                    'teamid': f"TeamID_{depth_row['sportsdata_team_id']}",
                    'position': depth_row['position'],
                    'reason': 'Unknown team mapping'
                })
                continue
            
            # Filter roster to same team for better matching
            team_roster = roster_df[roster_df['teamid'] == depth_team]
            
            if team_roster.empty:
                unmatched.append({
                    'sportsdata_playername': depth_name,
                    'teamid': depth_team,
                    'position': depth_row['position'],
                    'reason': 'No players found for team in roster'
                })
                continue
            
            best_match = None
            best_score = 0.0
            
            for _, roster_row in team_roster.iterrows():
                roster_name = roster_row['playername']
                score = self.similarity_score(depth_name, roster_name)
                
                # Require minimum 85% similarity for a match
                if score > best_score and score >= 0.85:
                    best_score = score
                    best_match = roster_row
            
            if best_match is not None:
                matches.append({
                    'our_playerid': best_match['playerid'],
                    'our_playername': best_match['playername'],
                    'sportsdata_playerid': depth_row['sportsdata_player_id'],
                    'sportsdata_playername': depth_row['player_name'],
                    'teamid': depth_team,
                    'position_category': depth_row['position_category'],
                    'position': depth_row['position'],
                    'depth_order': depth_row['depth_order'],
                    'match_confidence': round(best_score, 3),
                    'depth_chart_id': depth_row['depth_chart_id']
                })
            else:
                unmatched.append({
                    'sportsdata_playername': depth_name,
                    'teamid': depth_team,
                    'position': depth_row['position'],
                    'reason': 'No name match above 85% threshold'
                })
        
        print(f"✓ Successfully matched {len(matches)} players")
        print(f"⚠️  Could not match {len(unmatched)} players")
        
        return matches, unmatched

    def add_depth_columns_if_missing(self):
        """Add depth_order and previous_depth_order columns if they don't exist"""
        conn = self.connect_to_database()
        if not conn:
            return False
        
        try:
            cursor = conn.cursor()
            
            # Add current depth_order column
            cursor.execute("""
                SELECT column_name FROM information_schema.columns 
                WHERE table_schema = 'stats' AND table_name = 'currentseasonroster' 
                AND column_name = 'depth_order'
            """)
            
            if not cursor.fetchone():
                cursor.execute("ALTER TABLE stats.currentseasonroster ADD COLUMN depth_order INTEGER")
                print("✓ Added depth_order column")
            
            # Add previous_depth_order column
            cursor.execute("""
                SELECT column_name FROM information_schema.columns 
                WHERE table_schema = 'stats' AND table_name = 'currentseasonroster' 
                AND column_name = 'previous_depth_order'
            """)
            
            if not cursor.fetchone():
                cursor.execute("ALTER TABLE stats.currentseasonroster ADD COLUMN previous_depth_order INTEGER")
                print("✓ Added previous_depth_order column")
            
            # Add depth_order_updated timestamp
            cursor.execute("""
                SELECT column_name FROM information_schema.columns 
                WHERE table_schema = 'stats' AND table_name = 'currentseasonroster' 
                AND column_name = 'depth_order_updated'
            """)
            
            if not cursor.fetchone():
                cursor.execute("ALTER TABLE stats.currentseasonroster ADD COLUMN depth_order_updated TIMESTAMP")
                print("✓ Added depth_order_updated column")
            
            conn.commit()
            cursor.close()
            conn.close()
            return True
            
        except Exception as e:
            print(f"✗ Error adding columns: {e}")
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
            print(f"📊 Current State:")
            print(f"   • Total players: {stats[0]:,}")
            print(f"   • With depth_order: {stats[1]:,}")
            print(f"   • With previous_depth_order: {stats[2]:,}")
            
            if stats[1] == 0 and stats[2] == 0:
                print("✅ Already clean - no depth data to reset")
                cursor.close()
                conn.close()
                return True
            
            # Confirm reset
            print(f"\n⚠️  This will reset ALL depth chart data to NULL")
            response = input("Continue? (yes/no): ").lower().strip()
            
            if response != 'yes':
                print("❌ Reset cancelled")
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
            
            print(f"✅ Successfully reset depth data for {reset_count:,} players")
            print("🔄 Ready for clean first load!")
            
            cursor.close()
            conn.close()
            return True
            
        except Exception as e:
            print(f"✗ Error resetting data: {e}")
            if conn:
                conn.rollback()
                conn.close()
            return False

    def update_depth_charts(self) -> bool:
        """Main method to update depth chart information - FIXED VERSION"""
        print("🚀 Starting depth chart update process...")
        
        # Add columns if needed
        if not self.add_depth_columns_if_missing():
            return False
        
        # Fetch data
        depth_df = self.fetch_depth_charts_from_api()
        if depth_df.empty:
            print("✗ Failed to fetch depth chart data")
            return False
        
        roster_df = self.get_current_roster()
        if roster_df.empty:
            print("✗ Failed to fetch roster data")
            return False
        
        # Match players
        matches, unmatched = self.match_players(depth_df, roster_df)
        
        if not matches:
            print("✗ No player matches found")
            return False
        
        # Group matches by player to handle multiple positions correctly
        player_positions = defaultdict(list)
        
        for match in matches:
            player_id = match['our_playerid']
            player_positions[player_id].append(match)
        
        print(f"🔄 Processing {len(player_positions)} unique players with {len(matches)} total positions")
        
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
                # Priority: Offense > Defense > Special Teams, then by lowest depth_order
                primary_position = min(positions, key=lambda x: (
                    0 if x['position_category'] == 'OFF' else 1 if x['position_category'] == 'DEF' else 2,
                    x['depth_order']
                ))
                
                # Get current depth for this player
                cursor.execute("""
                    SELECT depth_order, previous_depth_order 
                    FROM stats.currentseasonroster 
                    WHERE playerid = %s
                """, (player_id,))
                
                current_data = cursor.fetchone()
                current_depth = current_data[0] if current_data else None
                current_previous = current_data[1] if current_data else None
                
                new_depth = primary_position['depth_order']
                
                # Only update if there's actually a change OR it's the first time setting
                if current_depth is None:
                    # First time setting depth - no previous value
                    cursor.execute("""
                        UPDATE stats.currentseasonroster 
                        SET depth_order = %s,
                            depth_order_updated = CURRENT_TIMESTAMP
                        WHERE playerid = %s
                    """, (new_depth, player_id))
                    
                    if cursor.rowcount > 0:
                        updates += 1
                    
                elif current_depth != new_depth:
                    # Actual depth change - preserve previous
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
                        
                        direction = "↑" if new_depth < current_depth else "↓"
                        change_details.append({
                            'name': primary_position['our_playername'],
                            'team': primary_position['teamid'],
                            'position': primary_position['position'],
                            'old_depth': current_depth,
                            'new_depth': new_depth,
                            'direction': direction
                        })
                
                # If depth hasn't changed, do nothing (no update needed)
            
            conn.commit()
            
            print(f"✅ Successfully processed {len(player_positions)} unique players")
            print(f"📈 {updates} players had depth data updated")  
            print(f"🔄 {actual_changes} players had actual depth changes")
            
            if actual_changes == 0:
                print("✅ No depth changes detected (expected for first load)")
            else:
                print(f"\n🔄 Recent Depth Changes:")
                for change in change_details[:10]:  # Show first 10
                    print(f"   • {change['name']} ({change['team']}): {change['old_depth']} → {change['new_depth']} {change['direction']}")
                
                if len(change_details) > 10:
                    print(f"   ... and {len(change_details) - 10} more changes")
            
            # Show sample of matches for verification
            sample_matches = list(player_positions.values())[:5]  # First 5 unique players
            if sample_matches:
                print(f"\n📋 Sample matches (first 5 unique players):")
                for i, positions in enumerate(sample_matches):
                    primary = positions[0]  # Show primary position
                    position_count = len(positions)
                    position_suffix = f" (+{position_count-1} more)" if position_count > 1 else ""
                    print(f"   {i+1}. {primary['our_playername']} → {primary['sportsdata_playername']} "
                          f"({primary['teamid']}, {primary['position']}, Depth: {primary['depth_order']}, "
                          f"Confidence: {primary['match_confidence']}){position_suffix}")
            
            # Show sample of unmatched players
            if unmatched:
                print(f"\n⚠️  Unmatched players (first 10):")
                for i, player in enumerate(unmatched[:10]):
                    print(f"   {i+1}. {player['sportsdata_playername']} ({player['teamid']}) - "
                          f"{player['position']} - {player['reason']}")
                
                if len(unmatched) > 10:
                    print(f"   ... and {len(unmatched) - 10} more")
            
            cursor.close()
            conn.close()
            return True
            
        except Exception as e:
            print(f"✗ Error updating database: {e}")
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
            print(f"\n📊 Depth Chart Summary:")
            print(f"   • Total Players: {stats[0]:,}")
            print(f"   • Players with Depth Data: {stats[1]:,}")
            print(f"   • Starting Position Players: {stats[2]:,}")
            print(f"   • Players with Depth Changes: {stats[3]:,}")
            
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
                print(f"\n📈 Depth Order Distribution:")
                for depth, count in depth_dist:
                    print(f"   • Depth {depth}: {count:,} players")
            
            # Recent depth changes
            cursor.execute("""
                SELECT playername, teamid, previous_depth_order, depth_order, depth_order_updated
                FROM stats.currentseasonroster 
                WHERE previous_depth_order IS NOT NULL 
                AND depth_order != previous_depth_order
                AND depth_order_updated IS NOT NULL
                ORDER BY depth_order_updated DESC
                LIMIT 10
            """)
            
            changes = cursor.fetchall()
            if changes:
                print(f"\n🔄 Recent Depth Changes:")
                for change in changes:
                    direction = "↑" if change[3] < change[2] else "↓"
                    timestamp = change[4].strftime('%Y-%m-%d %H:%M') if change[4] else 'Unknown'
                    print(f"   • {change[0]} ({change[1]}): {change[2]} → {change[3]} {direction} ({timestamp})")
            else:
                print(f"\n✅ No recent depth changes found")
            
            cursor.close()
            conn.close()
            
        except Exception as e:
            print(f"✗ Error retrieving summary: {e}")
            if conn:
                conn.close()

    def check_first_load_status(self):
        """Check if this is truly a first load or if data already exists"""
        
        conn = self.connect_to_database()
        if not conn:
            return
        
        try:
            cursor = conn.cursor()
            
            print("🔍 FIRST LOAD VERIFICATION")
            print("="*50)
            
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
            print(f"📋 Existing depth chart columns: {existing_columns}")
            
            if not existing_columns:
                print("✅ This appears to be a true first load - no depth columns exist yet")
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
            
            print(f"📊 Current Database State:")
            print(f"   • Total players: {stats[0]}")
            print(f"   • Players with depth_order: {stats[1]}")
            print(f"   • Players with previous_depth_order: {stats[2]}")
            print(f"   • Players with update timestamps: {stats[3]}")
            
            if stats[4]:
                print(f"   • Earliest update: {stats[4]}")
                print(f"   • Latest update: {stats[5]}")
            
            # Determine load type
            if stats[1] == 0:
                print("✅ TRUE FIRST LOAD - No existing depth data")
            elif stats[2] == 0:
                print("⚠️  SECOND+ LOAD - Has depth data but no previous depth tracking")  
            else:
                print("🔄 ONGOING UPDATES - Has both current and previous depth data")
                
            # Show sample of existing data
            if stats[1] > 0:
                print(f"\n📋 Sample of existing depth data:")
                cursor.execute("""
                    SELECT playername, teamid, depth_order, previous_depth_order, depth_order_updated
                    FROM stats.currentseasonroster 
                    WHERE depth_order IS NOT NULL
                    ORDER BY depth_order_updated DESC NULLS LAST
                    LIMIT 10
                """)
                
                for row in cursor.fetchall():
                    timestamp = row[4].strftime('%Y-%m-%d %H:%M') if row[4] else 'No timestamp'
                    print(f"   • {row[0]} ({row[1]}): depth={row[2]}, prev={row[3]}, updated={timestamp}")
            
            cursor.close()
            conn.close()
            
        except Exception as e:
            print(f"✗ Error checking first load status: {e}")
            if conn:
                conn.close()

# Usage
if __name__ == "__main__":
    updater = NFLDepthChartUpdater()
    
    print("="*60)
    print("🏈 NFL DEPTH CHART UPDATER - FIXED VERSION")
    print("="*60)
    
    # Check current status
    updater.check_first_load_status()
    
    # Ask user what they want to do
    print(f"\nWhat would you like to do?")
    print("1. Run depth chart update")
    print("2. Reset all data and run fresh update")
    print("3. Just reset data")
    print("4. Show current summary")
    
    choice = input("\nEnter choice (1-4): ").strip()
    
    if choice == "1":
        print(f"\n🚀 Running depth chart update...")
        success = updater.update_depth_charts()
        if success:
            print(f"\n✅ Update completed!")
            updater.show_depth_chart_summary()
        else:
            print(f"\n❌ Update failed")
    
    elif choice == "2":
        print(f"\n🔄 Resetting data and running fresh update...")
        if updater.reset_all_depth_data():
            success = updater.update_depth_charts()
            if success:
                print(f"\n✅ Fresh update completed!")
                updater.show_depth_chart_summary()
            else:
                print(f"\n❌ Update failed")
        else:
            print(f"\n❌ Reset failed")
    
    elif choice == "3":
        print(f"\n🔄 Resetting all depth data...")
        if updater.reset_all_depth_data():
            print(f"\n✅ Reset completed!")
        else:
            print(f"\n❌ Reset failed")
    
    elif choice == "4":
        print(f"\n📊 Current depth chart summary:")
        updater.show_depth_chart_summary()
    
    else:
        print(f"\n❌ Invalid choice")