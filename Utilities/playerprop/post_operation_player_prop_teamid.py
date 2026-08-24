"""
NFL Player Props - Team ID Updater
===================================

This module updates the teamid field in the playerpropline table by looking up
player information from the offense table based on gamesummaryid and player name.

Process:
    1. Find all playerpropline records where teamid is NULL
    2. For each record, look up the player in stats.offense table
    3. Match using gamesummaryid and player name
    4. Update playerpropline with the found playerid

Usage:
    updater = PlayerPropLineUpdater(connection_string=DATABASE_URL)
    updater.connect()
    updater.process_and_update_all()
    updater.disconnect()

Note:
    This is a post-operation script that should be run after player props
    data has been loaded but before analysis begins.
"""

import psycopg2
from typing import Optional, List, Tuple
import logging
from urllib.parse import urlparse
from Utilities.db_utilis import DATABASE_URL

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class PlayerPropLineUpdater:
    def __init__(self, connection_string: str = None, connection_params: dict = None):
        """
        Initialize the updater with database connection parameters.
        
        Args:
            connection_string: PostgreSQL connection string (e.g., postgresql://user:pass@host:port/db)
            connection_params: Dictionary with database connection parameters
        """
        if connection_string:
            self.connection_params = self._parse_connection_string(connection_string)
        elif connection_params:
            self.connection_params = connection_params
        else:
            raise ValueError("Either connection_string or connection_params must be provided")
        
        self.connection = None
    
    def _parse_connection_string(self, connection_string: str) -> dict:
        """Parse PostgreSQL connection string into connection parameters"""
        parsed = urlparse(connection_string)
        return {
            'host': parsed.hostname,
            'port': parsed.port or 5432,
            'database': parsed.path[1:],  # Remove leading slash
            'user': parsed.username,
            'password': parsed.password
        }
    
    def connect(self):
        """Establish database connection"""
        try:
            self.connection = psycopg2.connect(**self.connection_params)
            logger.info("Connected to PostgreSQL database successfully")
        except Exception as e:
            logger.error(f"Failed to connect to database: {e}")
            raise
    
    def disconnect(self):
        """Close database connection"""
        if self.connection:
            self.connection.close()
            logger.info("Database connection closed")
    
    def get_null_teamid_records(self) -> List[Tuple]:
        """
        Get records from stats.playerpropline where teamid is null
        
        Returns:
            List of tuples containing (id, gamesummaryid, player)
        """
        query = """
        SELECT id, gamesummaryid, player 
        FROM stats.playerpropline 
        WHERE teamid IS NULL
        """
        
        cursor = None
        try:
            cursor = self.connection.cursor()
            cursor.execute(query)
            records = cursor.fetchall()
            
            logger.info(f"Found {len(records)} records with null teamid")
            return records
        except Exception as e:
            logger.error(f"Error fetching records: {e}")
            return []
        finally:
            if cursor:
                cursor.close()
    
    def get_playerid_from_offense(self, gamesummaryid: int, player: str) -> Optional[int]:
        """
        Get playerid from stats.offense table based on gamesummaryid and player
        
        Args:
            gamesummaryid: Game summary ID
            player: Player name
            
        Returns:
            playerid if found, None otherwise
        """
        query = """
        SELECT playerid 
        FROM stats.offense 
        WHERE gamesummaryid = %s AND player = %s
        LIMIT 1
        """
        
        cursor = None
        try:
            cursor = self.connection.cursor()
            cursor.execute(query, (gamesummaryid, player))
            result = cursor.fetchone()
            
            return result[0] if result else None
        except Exception as e:
            logger.error(f"Error fetching playerid for gamesummaryid={gamesummaryid}, player='{player}': {e}")
            return None
        finally:
            if cursor:
                cursor.close()
    
    def update_playerpropline_record(self, record_id: int, playerid: int) -> bool:
        """
        Update a specific playerpropline record with the playerid
        
        Args:
            record_id: ID of the playerpropline record to update
            playerid: Player ID to set
            
        Returns:
            True if update was successful, False otherwise
        """
        query = """
        UPDATE stats.playerpropline 
        SET playerid = %s 
        WHERE id = %s
        """
        
        cursor = None
        try:
            cursor = self.connection.cursor()
            cursor.execute(query, (playerid, record_id))
            
            if cursor.rowcount > 0:
                logger.info(f"Updated record {record_id} with playerid {playerid}")
                return True
            else:
                logger.warning(f"No rows updated for record {record_id}")
                return False
                
        except Exception as e:
            logger.error(f"Error updating record {record_id}: {e}")
            return False
        finally:
            if cursor:
                cursor.close()
    
    def process_updates(self, commit_batch_size: int = 100) -> dict:
        """
        Main method to process all updates
        
        Args:
            commit_batch_size: Number of updates to commit at once
            
        Returns:
            Dictionary with update statistics
        """
        stats = {
            'total_records': 0,
            'successful_updates': 0,
            'failed_updates': 0,
            'no_playerid_found': 0
        }
        
        try:
            # Get all records with null teamid
            null_records = self.get_null_teamid_records()
            stats['total_records'] = len(null_records)
            
            if not null_records:
                logger.info("No records found with null teamid")
                return stats
            
            update_count = 0
            
            for record_id, gamesummaryid, player in null_records:
                # Get playerid from offense table
                playerid = self.get_playerid_from_offense(gamesummaryid, player)
                
                if playerid is None:
                    logger.warning(f"No playerid found for gamesummaryid={gamesummaryid}, player='{player}'")
                    stats['no_playerid_found'] += 1
                    continue
                
                # Update the record
                if self.update_playerpropline_record(record_id, playerid):
                    stats['successful_updates'] += 1
                    update_count += 1
                    
                    # Commit in batches
                    if update_count % commit_batch_size == 0:
                        self.connection.commit()
                        logger.info(f"Committed batch of {commit_batch_size} updates")
                else:
                    stats['failed_updates'] += 1
            
            # Final commit
            self.connection.commit()
            logger.info("All updates committed successfully")
            
        except Exception as e:
            logger.error(f"Error during processing: {e}")
            self.connection.rollback()
            raise
        
        return stats
    
    def run(self, commit_batch_size: int = 100) -> dict:
        """
        Run the complete update process
        
        Args:
            commit_batch_size: Number of updates to commit at once
            
        Returns:
            Dictionary with update statistics
        """
        try:
            self.connect()
            stats = self.process_updates(commit_batch_size)
            
            logger.info("Update Summary:")
            logger.info(f"Total records processed: {stats['total_records']}")
            logger.info(f"Successful updates: {stats['successful_updates']}")
            logger.info(f"Failed updates: {stats['failed_updates']}")
            logger.info(f"No playerid found: {stats['no_playerid_found']}")
            
            return stats
            
        finally:
            self.disconnect()


def main():
    # Your Supabase PostgreSQL connection string
    connection_string = DATABASE_URL
    
    try:
        # Create updater instance with connection string
        updater = PlayerPropLineUpdater(connection_string=connection_string)
        
        # Run the update process
        results = updater.run(commit_batch_size=50)
        
        print("\nUpdate completed successfully!")
        print(f"Records processed: {results['total_records']}")
        print(f"Successfully updated: {results['successful_updates']}")
        print(f"Failed updates: {results['failed_updates']}")
        print(f"No playerid found: {results['no_playerid_found']}")
        
    except Exception as e:
        print(f"Error: {e}")
        logger.error(f"Script failed: {e}")


if __name__ == "__main__":
    main()