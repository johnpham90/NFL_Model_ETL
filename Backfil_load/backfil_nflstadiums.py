"""
NFL Stadiums Data Loader
=========================

This module populates the nflstadiums table with accurate location data for
all 32 NFL stadiums. This data is used for weather lookup and travel distance
calculations.

Stadium Data Includes:
    - teamid: 3-letter team code
    - stadium_name: Current stadium name
    - city, state: Location
    - latitude, longitude: GPS coordinates for weather API
    - elevation: Altitude in meters (affects gameplay)
    - surface: Field surface type (Grass, FieldTurf, etc.)
    - capacity: Seating capacity
    - opened: Year stadium opened
    - dome: Boolean for indoor/outdoor

All 32 Teams Included:
    AFC East: BUF, MIA, NWE, NYJ
    AFC North: BAL, CIN, CLE, PIT
    AFC South: HOU, IND, JAX, TEN
    AFC West: DEN, KAN, LAC, LVR
    NFC East: DAL, NYG, PHI, WAS
    NFC North: CHI, DET, GNB, MIN
    NFC South: ATL, CAR, NOR, TAM
    NFC West: ARI, LAR, SEA, SFO

Usage:
    # Load all stadium data
    load_stadiums_to_database(NFL_STADIUMS)

Note:
    Coordinates are precisely positioned at each stadium for accurate
    weather data retrieval from Open-Meteo API.
"""

import pandas as pd
import logging
from typing import Dict, List, Tuple
from sqlalchemy import text

# Import database utilities
import psycopg2
from sqlalchemy import create_engine
import pandas as pd
from Utilities.db_utilis import get_connection

def execute_query(query):
    """Execute a query and return results as a pandas DataFrame"""
    try:
        engine = get_connection()
        if engine is None:
            return None
        
        df = pd.read_sql_query(query, engine)
        print("Query executed successfully.")
        return df
    except Exception as error:
        print(f'Error executing query: {error}')
        return None

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# NFL Stadium data with precise coordinates and team IDs
NFL_STADIUMS = {
    # AFC East
    "Buffalo Bills": {
        "teamid": "BUF",
        "stadium_name": "Highmark Stadium",
        "city": "Orchard Park",
        "state": "NY",
        "latitude": 42.7738,
        "longitude": -78.7870,
        "elevation": 178,
        "surface": "FieldTurf",
        "capacity": 71608,
        "opened": 1973,
        "dome": False
    },
    "Miami Dolphins": {
        "teamid": "MIA",
        "stadium_name": "Hard Rock Stadium", 
        "city": "Miami Gardens",
        "state": "FL",
        "latitude": 25.9580,
        "longitude": -80.2389,
        "elevation": 2,
        "surface": "Grass",
        "capacity": 65326,
        "opened": 1987,
        "dome": False
    },
    "New England Patriots": {
        "teamid": "NWE",
        "stadium_name": "Gillette Stadium",
        "city": "Foxborough", 
        "state": "MA",
        "latitude": 42.0909,
        "longitude": -71.2643,
        "elevation": 42,
        "surface": "FieldTurf",
        "capacity": 65878,
        "opened": 2002,
        "dome": False
    },
    "New York Jets": {
        "teamid": "NYJ",
        "stadium_name": "MetLife Stadium",
        "city": "East Rutherford",
        "state": "NJ", 
        "latitude": 40.8135,
        "longitude": -74.0745,
        "elevation": 3,
        "surface": "FieldTurf",
        "capacity": 82500,
        "opened": 2010,
        "dome": False
    },
    
    # AFC North
    "Baltimore Ravens": {
        "teamid": "BAL",
        "stadium_name": "M&T Bank Stadium",
        "city": "Baltimore",
        "state": "MD",
        "latitude": 39.2780,
        "longitude": -76.6227,
        "elevation": 18,
        "surface": "Grass",
        "capacity": 71008,
        "opened": 1998,
        "dome": False
    },
    "Cincinnati Bengals": {
        "teamid": "CIN",
        "stadium_name": "Paycor Stadium", 
        "city": "Cincinnati",
        "state": "OH",
        "latitude": 39.0955,
        "longitude": -84.5160,
        "elevation": 167,
        "surface": "FieldTurf",
        "capacity": 65515,
        "opened": 2000,
        "dome": False
    },
    "Cleveland Browns": {
        "teamid": "CLE",
        "stadium_name": "FirstEnergy Stadium",
        "city": "Cleveland",
        "state": "OH",
        "latitude": 41.5061,
        "longitude": -81.6995,
        "elevation": 183,
        "surface": "Grass",
        "capacity": 67431,
        "opened": 1999,
        "dome": False
    },
    "Pittsburgh Steelers": {
        "teamid": "PIT",
        "stadium_name": "Acrisure Stadium",
        "city": "Pittsburgh",
        "state": "PA",
        "latitude": 40.4468,
        "longitude": -80.0158,
        "elevation": 229,
        "surface": "Grass",
        "capacity": 68400,
        "opened": 2001,
        "dome": False
    },
    
    # AFC South  
    "Houston Texans": {
        "teamid": "HOU",
        "stadium_name": "NRG Stadium",
        "city": "Houston",
        "state": "TX",
        "latitude": 29.6847,
        "longitude": -95.4107,
        "elevation": 11,
        "surface": "Grass",
        "capacity": 72220,
        "opened": 2002,
        "dome": True
    },
    "Indianapolis Colts": {
        "teamid": "IND",
        "stadium_name": "Lucas Oil Stadium",
        "city": "Indianapolis",
        "state": "IN",
        "latitude": 39.7601,
        "longitude": -86.1639,
        "elevation": 214,
        "surface": "FieldTurf",
        "capacity": 70000,
        "opened": 2008,
        "dome": True
    },
    "Jacksonville Jaguars": {
        "teamid": "JAX",
        "stadium_name": "TIAA Bank Field",
        "city": "Jacksonville",
        "state": "FL",
        "latitude": 30.3240,
        "longitude": -81.6373,
        "elevation": 8,
        "surface": "Grass",
        "capacity": 67814,
        "opened": 1995,
        "dome": False
    },
    "Tennessee Titans": {
        "teamid": "TEN",
        "stadium_name": "Nissan Stadium",
        "city": "Nashville",
        "state": "TN",
        "latitude": 36.1665,
        "longitude": -86.7713,
        "elevation": 121,
        "surface": "Grass",
        "capacity": 69143,
        "opened": 1999,
        "dome": False
    },
    
    # AFC West
    "Denver Broncos": {
        "teamid": "DEN",
        "stadium_name": "Empower Field at Mile High",
        "city": "Denver",
        "state": "CO",
        "latitude": 39.7439,
        "longitude": -105.0201,
        "elevation": 1609,
        "surface": "Grass",
        "capacity": 76125,
        "opened": 2001,
        "dome": False
    },
    "Kansas City Chiefs": {
        "teamid": "KAN",
        "stadium_name": "Arrowhead Stadium",
        "city": "Kansas City",
        "state": "MO",
        "latitude": 39.0489,
        "longitude": -94.4839,
        "elevation": 244,
        "surface": "Grass",
        "capacity": 76416,
        "opened": 1972,
        "dome": False
    },
    "Las Vegas Raiders": {
        "teamid": "LVR",
        "stadium_name": "Allegiant Stadium",
        "city": "Las Vegas",
        "state": "NV",
        "latitude": 36.0909,
        "longitude": -115.1833,
        "elevation": 610,
        "surface": "Grass",
        "capacity": 65000,
        "opened": 2020,
        "dome": True
    },
    "Los Angeles Chargers": {
        "teamid": "LAC",
        "stadium_name": "SoFi Stadium",
        "city": "Inglewood",
        "state": "CA",
        "latitude": 33.9535,
        "longitude": -118.3392,
        "elevation": 30,
        "surface": "FieldTurf",
        "capacity": 70240,
        "opened": 2020,
        "dome": False
    },
    
    # NFC East
    "Dallas Cowboys": {
        "teamid": "DAL",
        "stadium_name": "AT&T Stadium",
        "city": "Arlington",
        "state": "TX",
        "latitude": 32.7473,
        "longitude": -97.0945,
        "elevation": 174,
        "surface": "FieldTurf",
        "capacity": 80000,
        "opened": 2009,
        "dome": True
    },
    "New York Giants": {
        "teamid": "NYG",
        "stadium_name": "MetLife Stadium",
        "city": "East Rutherford",
        "state": "NJ",
        "latitude": 40.8135,
        "longitude": -74.0745,
        "elevation": 3,
        "surface": "FieldTurf", 
        "capacity": 82500,
        "opened": 2010,
        "dome": False
    },
    "Philadelphia Eagles": {
        "teamid": "PHI",
        "stadium_name": "Lincoln Financial Field",
        "city": "Philadelphia",
        "state": "PA",
        "latitude": 39.9008,
        "longitude": -75.1675,
        "elevation": 9,
        "surface": "Grass",
        "capacity": 69596,
        "opened": 2003,
        "dome": False
    },
    "Washington Commanders": {
        "teamid": "WAS",
        "stadium_name": "Northwest Stadium",
        "city": "Landover",
        "state": "MD",
        "latitude": 38.9076,
        "longitude": -76.8645,
        "elevation": 75,
        "surface": "Grass",
        "capacity": 67617,
        "opened": 1997,
        "dome": False
    },
    
    # NFC North
    "Chicago Bears": {
        "teamid": "CHI",
        "stadium_name": "Soldier Field",
        "city": "Chicago",
        "state": "IL",
        "latitude": 41.8623,
        "longitude": -87.6167,
        "elevation": 182,
        "surface": "Grass",
        "capacity": 61500,
        "opened": 1924,
        "dome": False
    },
    "Detroit Lions": {
        "teamid": "DET",
        "stadium_name": "Ford Field",
        "city": "Detroit",
        "state": "MI",
        "latitude": 42.3400,
        "longitude": -83.0456,
        "elevation": 186,
        "surface": "FieldTurf",
        "capacity": 65000,
        "opened": 2002,
        "dome": True
    },
    "Green Bay Packers": {
        "teamid": "GNB",
        "stadium_name": "Lambeau Field",
        "city": "Green Bay",
        "state": "WI",
        "latitude": 44.5013,
        "longitude": -88.0622,
        "elevation": 195,
        "surface": "Grass",
        "capacity": 81441,
        "opened": 1957,
        "dome": False
    },
    "Minnesota Vikings": {
        "teamid": "MIN",
        "stadium_name": "U.S. Bank Stadium",
        "city": "Minneapolis",
        "state": "MN",
        "latitude": 44.9738,
        "longitude": -93.2581,
        "elevation": 267,
        "surface": "FieldTurf",
        "capacity": 66860,
        "opened": 2016,
        "dome": True
    },
    
    # NFC South
    "Atlanta Falcons": {
        "teamid": "ATL",
        "stadium_name": "Mercedes-Benz Stadium",
        "city": "Atlanta",
        "state": "GA",
        "latitude": 33.7553,
        "longitude": -84.4006,
        "elevation": 320,
        "surface": "FieldTurf",
        "capacity": 71000,
        "opened": 2017,
        "dome": True
    },
    "Carolina Panthers": {
        "teamid": "CAR",
        "stadium_name": "Bank of America Stadium",
        "city": "Charlotte",
        "state": "NC",
        "latitude": 35.2258,
        "longitude": -80.8528,
        "elevation": 213,
        "surface": "Grass",
        "capacity": 75523,
        "opened": 1996,
        "dome": False
    },
    "New Orleans Saints": {
        "teamid": "NOR",
        "stadium_name": "Caesars Superdome",
        "city": "New Orleans",
        "state": "LA",
        "latitude": 29.9511,
        "longitude": -90.0812,
        "elevation": -4,
        "surface": "FieldTurf",
        "capacity": 73208,
        "opened": 1975,
        "dome": True
    },
    "Tampa Bay Buccaneers": {
        "teamid": "TAM",
        "stadium_name": "Raymond James Stadium",
        "city": "Tampa",
        "state": "FL",
        "latitude": 27.9759,
        "longitude": -82.5033,
        "elevation": 8,
        "surface": "Grass",
        "capacity": 65618,
        "opened": 1998,
        "dome": False
    },
    
    # NFC West
    "Arizona Cardinals": {
        "teamid": "ARI",
        "stadium_name": "State Farm Stadium",
        "city": "Glendale",
        "state": "AZ",
        "latitude": 33.5276,
        "longitude": -112.2626,
        "elevation": 345,
        "surface": "Grass",
        "capacity": 63400,
        "opened": 2006,
        "dome": True
    },
    "Los Angeles Rams": {
        "teamid": "LAR",
        "stadium_name": "SoFi Stadium",
        "city": "Inglewood",
        "state": "CA",
        "latitude": 33.9535,
        "longitude": -118.3392,
        "elevation": 30,
        "surface": "FieldTurf",
        "capacity": 70240,
        "opened": 2020,
        "dome": False
    },
    "San Francisco 49ers": {
        "teamid": "SFO",
        "stadium_name": "Levi's Stadium",
        "city": "Santa Clara",
        "state": "CA",
        "latitude": 37.4032,
        "longitude": -121.9700,
        "elevation": 13,
        "surface": "Grass",
        "capacity": 68500,
        "opened": 2014,
        "dome": False
    },
    "Seattle Seahawks": {
        "teamid": "SEA",
        "stadium_name": "Lumen Field",
        "city": "Seattle",
        "state": "WA",
        "latitude": 47.5952,
        "longitude": -122.3316,
        "elevation": 17,
        "surface": "FieldTurf",
        "capacity": 69000,
        "opened": 2002,
        "dome": False
    },
    
    # Historical Teams (for backfill data)
    "Oakland Raiders": {
        "teamid": "OAK",
        "stadium_name": "Oakland Coliseum",
        "city": "Oakland",
        "state": "CA",
        "latitude": 37.7516,
        "longitude": -122.2005,
        "elevation": 2,
        "surface": "Grass",
        "capacity": 63132,
        "opened": 1966,
        "dome": False
    },
    "San Diego Chargers": {
        "teamid": "SDG",
        "stadium_name": "Qualcomm Stadium",
        "city": "San Diego",
        "state": "CA",
        "latitude": 32.7831,
        "longitude": -117.1195,
        "elevation": 49,
        "surface": "Grass",
        "capacity": 70561,
        "opened": 1967,
        "dome": False
    },
    "St. Louis Rams": {
        "teamid": "STL",
        "stadium_name": "Edward Jones Dome",
        "city": "St. Louis",
        "state": "MO",
        "latitude": 38.6327,
        "longitude": -90.1880,
        "elevation": 141,
        "surface": "FieldTurf",
        "capacity": 66000,
        "opened": 1995,
        "dome": True
    }
}

class NFLStadiumBackfill:
    def __init__(self):
        """Initialize the NFL Stadium Backfill utility"""
        self.engine = None
        
    def connect_database(self):
        """Establish database connection using your utility"""
        try:
            self.engine = get_connection()
            if self.engine is None:
                raise Exception("Failed to get database connection")
            logger.info("Connected to Supabase PostgreSQL database")
        except Exception as e:
            logger.error(f"Database connection failed: {e}")
            raise
            
    def create_stadium_table(self):
        """Create the NFL stadiums table if it doesn't exist"""
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS stats.nflstadiums (
            id SERIAL PRIMARY KEY,
            team_name VARCHAR(50) NOT NULL UNIQUE,
            teamid VARCHAR(3) NOT NULL,
            stadium_name VARCHAR(100) NOT NULL,
            city VARCHAR(50) NOT NULL,
            state VARCHAR(2) NOT NULL,
            latitude DECIMAL(10, 7) NOT NULL,
            longitude DECIMAL(10, 7) NOT NULL,
            elevation INTEGER,
            surface VARCHAR(20),
            capacity INTEGER,
            opened INTEGER,
            dome BOOLEAN DEFAULT FALSE,
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW()
        );
        """
        
        try:
            with self.engine.connect() as conn:
                conn.execute(text(create_table_sql))
                conn.commit()
            logger.info("Stadium table created/verified")
        except Exception as e:
            logger.error(f"Error creating table: {e}")
            raise
            
    def insert_stadium_data(self):
        """Insert or update stadium data using pandas DataFrame"""
        try:
            # Convert stadium data to DataFrame
            stadium_records = []
            for team_name, stadium_data in NFL_STADIUMS.items():
                record = {
                    'team_name': team_name,
                    **stadium_data
                }
                stadium_records.append(record)
            
            df = pd.DataFrame(stadium_records)
            
            # Use pandas to_sql with upsert-like behavior
            # First, try to insert new records
            with self.engine.connect() as conn:
                # Check existing teams
                existing_df = pd.read_sql_query(
                    "SELECT team_name FROM stats.nflstadiums", 
                    conn
                )
                existing_teams = set(existing_df['team_name'].tolist()) if not existing_df.empty else set()
                
                # Insert new teams
                new_teams_df = df[~df['team_name'].isin(existing_teams)]
                if not new_teams_df.empty:
                    new_teams_df.to_sql(
                        'nflstadiums', 
                        conn, 
                        schema='stats',
                        if_exists='append', 
                        index=False
                    )
                    logger.info(f"Inserted {len(new_teams_df)} new stadiums")
                
                # Update existing teams
                existing_teams_df = df[df['team_name'].isin(existing_teams)]
                for _, row in existing_teams_df.iterrows():
                    update_sql = """
                    UPDATE stats.nflstadiums SET
                        teamid = %(teamid)s,
                        stadium_name = %(stadium_name)s,
                        city = %(city)s,
                        state = %(state)s,
                        latitude = %(latitude)s,
                        longitude = %(longitude)s,
                        elevation = %(elevation)s,
                        surface = %(surface)s,
                        capacity = %(capacity)s,
                        opened = %(opened)s,
                        dome = %(dome)s,
                        updated_at = NOW()
                    WHERE team_name = %(team_name)s
                    """
                    conn.execute(text(update_sql), row.to_dict())
                
                if not existing_teams_df.empty:
                    logger.info(f"Updated {len(existing_teams_df)} existing stadiums")
                
                conn.commit()
                
            total_processed = len(new_teams_df) + len(existing_teams_df)
            logger.info(f"Successfully processed {total_processed} stadiums")
            
        except Exception as e:
            logger.error(f"Error inserting stadium data: {e}")
            raise
            
    def verify_data(self):
        """Verify the inserted stadium data"""
        try:
            # Get count
            count_df = execute_query("SELECT COUNT(*) as count FROM stats.nflstadiums")
            count = count_df['count'].iloc[0] if count_df is not None else 0
            
            # Get sample data
            sample_df = execute_query("""
                SELECT team_name, teamid, stadium_name, city, state, latitude, longitude, dome 
                FROM stats.nflstadiums 
                ORDER BY team_name
                LIMIT 10
            """)
            
            logger.info(f"Total stadiums in database: {count}")
            logger.info("Sample stadium data:")
            
            if sample_df is not None:
                for _, row in sample_df.iterrows():
                    logger.info(f"  {row['team_name']} ({row['teamid']}) | {row['stadium_name']} | {row['city']}, {row['state']} | ({row['latitude']}, {row['longitude']}) | Dome: {row['dome']}")
            
            return sample_df
            
        except Exception as e:
            logger.error(f"Error verifying data: {e}")
            raise
            
    def get_stadium_coordinates(self, team_name: str) -> Tuple[float, float]:
        """Get coordinates for a specific team"""
        try:
            query = "SELECT latitude, longitude FROM stats.nflstadiums WHERE team_name = %(team_name)s"
            df = execute_query(query.replace("%(team_name)s", f"'{team_name}'"))
            
            if df is not None and not df.empty:
                return df.iloc[0]['latitude'], df.iloc[0]['longitude']
            else:
                raise ValueError(f"Stadium not found for team: {team_name}")
        except Exception as e:
            logger.error(f"Error getting coordinates: {e}")
            raise

def main():
    """Main execution function"""
    
    print("=== NFL Stadium Data Backfill to Supabase ===")
    print("This will create/update the stats.nflstadiums table")
    
    confirm = input("Continue? (y/n): ").strip().lower()
    if confirm != 'y':
        print("Cancelled.")
        return
        
    try:
        # Initialize and run backfill
        backfill = NFLStadiumBackfill()
        backfill.connect_database()
        backfill.create_stadium_table()
        backfill.insert_stadium_data()
        backfill.verify_data()
        
        print("\n✅ Stadium data backfill completed successfully!")
        print("Table: stats.nflstadiums")
        print("Ready for weather API integration!")
        
    except Exception as e:
        logger.error(f"Backfill process failed: {e}")
        print(f"❌ Error: {e}")

if __name__ == "__main__":
    main()