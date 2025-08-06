import requests
import pandas as pd
import logging
import time
from datetime import datetime, timedelta
from typing import Dict, List, Tuple, Optional
from sqlalchemy import create_engine, text
import json
import math
from prefect import task, flow
import sys
from typing import Dict
sys.path.append("c:/NFL Predictive Model/ETL/NFL_Model_ETL/")
from Utilities.db_utilis import get_connection, execute_query

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class NFLWeatherBackfill:
    def __init__(self):
        """Initialize the NFL Weather Backfill utility"""
        self.engine = None
        self.base_url = "https://historical-forecast-api.open-meteo.com/v1/forecast"
        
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
    
    def get_total_game_count(self) -> int:
        """Get total count of games in gamesummary for planning"""
        query = """
        SELECT COUNT(*) as total_games
        FROM stats.gamesummary gs
        LEFT JOIN stats.nflstadiums ns 
            ON ns.teamid = COALESCE(gs.neutral_site, gs.hometeamid)
        WHERE gs.game_date IS NOT NULL
        AND ns.latitude IS NOT NULL
        AND ns.longitude IS NOT NULL
        AND gs.game_date >= '2005-01-01'
        """
        
        try:
            df = execute_query(query)
            if df is not None and not df.empty:
                total = df['total_games'].iloc[0]
                logger.info(f"Total games available for weather backfill: {total}")
                return total
            return 0
        except Exception as e:
            logger.error(f"Error getting total game count: {e}")
            return 0

    def get_games_needing_weather(self, limit: int = 50) -> pd.DataFrame:
        """Get ALL games from gamesummary to populate the gameweather table"""
        query = f"""
        SELECT 
            gs.gamesummaryid,
            gs.game_date,
            gs.game_time,
            gs.season,
            gs.week,
            gs.hometeamid,
            gs.awayteamid,
            gs.neutral_site,
            COALESCE(gs.neutral_site, gs.hometeamid) as stadium_lookup,
            ns.latitude,
            ns.longitude,
            ns.stadium_name,
            ns.city,
            ns.state,
            ns.dome,
            ns.elevation
        FROM stats.gamesummary gs
        LEFT JOIN stats.nflstadiums ns 
            ON ns.teamid = COALESCE(gs.neutral_site, gs.hometeamid)
        LEFT JOIN stats.gameweather gw 
            ON gs.gamesummaryid = gw.gamesummaryid
        WHERE gw.gamesummaryid IS NULL  -- Not already in weather table
        AND gs.game_date IS NOT NULL
        AND ns.latitude IS NOT NULL
        AND ns.longitude IS NOT NULL
        AND gs.game_date >= '2005-01-01'  -- Reasonable date range for weather data
        ORDER BY gs.game_date DESC
        LIMIT {limit}
        """
        
        try:
            df = execute_query(query)
            if df is not None and not df.empty:
                logger.info(f"Found {len(df)} games needing weather data")
                return df
            else:
                logger.info("No games found needing weather data")
                return pd.DataFrame()
        except Exception as e:
            logger.error(f"Error getting games needing weather: {e}")
            return pd.DataFrame()

    def get_games_by_date_range(self, start_date: str = None, end_date: str = None, limit: int = 50) -> pd.DataFrame:
        """Get games within a specific date range"""
        date_filter = ""
        if start_date and end_date:
            date_filter = f"AND gs.game_date BETWEEN '{start_date}' AND '{end_date}'"
        elif start_date:
            date_filter = f"AND gs.game_date >= '{start_date}'"
        elif end_date:
            date_filter = f"AND gs.game_date <= '{end_date}'"
            
        query = f"""
        SELECT 
            gs.gamesummaryid,
            gs.game_date,
            gs.game_time,
            gs.season,
            gs.week,
            gs.hometeamid,
            gs.awayteamid,
            gs.neutral_site,
            COALESCE(gs.neutral_site, gs.hometeamid) as stadium_lookup,
            ns.latitude,
            ns.longitude,
            ns.stadium_name,
            ns.city,
            ns.state,
            ns.dome,
            ns.elevation
        FROM stats.gamesummary gs
        LEFT JOIN stats.nflstadiums ns 
            ON ns.teamid = COALESCE(gs.neutral_site, gs.hometeamid)
        LEFT JOIN stats.gameweather gw 
            ON gs.gamesummaryid = gw.gamesummaryid
        WHERE gw.gamesummaryid IS NULL  -- Not already in weather table
        AND gs.game_date IS NOT NULL
        AND ns.latitude IS NOT NULL
        AND ns.longitude IS NOT NULL
        {date_filter}
        ORDER BY gs.game_date DESC
        LIMIT {limit}
        """
        
        try:
            df = execute_query(query)
            if df is not None and not df.empty:
                logger.info(f"Found {len(df)} games in date range for weather data")
                return df
            else:
                logger.info("No games found in specified date range")
                return pd.DataFrame()
        except Exception as e:
            logger.error(f"Error getting games by date range: {e}")
            return pd.DataFrame()
    
    def get_weather_data(self, latitude: float, longitude: float, date: str, game_time: str = None) -> Dict:
        """Get weather data from Open-Meteo Historical Forecast API"""
        
        # Parse the date
        try:
            if isinstance(date, str):
                game_date = datetime.strptime(date, '%Y-%m-%d')
            else:
                game_date = date
        except ValueError:
            logger.error(f"Invalid date format: {date}")
            return {}
        
        # Format date for API
        date_str = game_date.strftime('%Y-%m-%d')
        
        # Determine game hour (default to 1 PM if no time provided)
        game_hour = 13  # 1 PM default
        if game_time:
            try:
                if isinstance(game_time, str):
                    time_obj = datetime.strptime(game_time, '%H:%M:%S')
                else:
                    time_obj = game_time
                game_hour = time_obj.hour
            except (ValueError, AttributeError):
                logger.warning(f"Could not parse game time: {game_time}, using default 1 PM")
        
        # API parameters for Open-Meteo Historical Forecast API
        params = {
            'latitude': latitude,
            'longitude': longitude,
            'start_date': date_str,
            'end_date': date_str,
            'hourly': [
                'temperature_2m',
                'relative_humidity_2m',
                'precipitation',
                'surface_pressure',
                'wind_speed_10m',
                'wind_direction_10m'
            ],
            'temperature_unit': 'fahrenheit',
            'wind_speed_unit': 'mph',
            'precipitation_unit': 'inch',
            'timezone': 'America/New_York'
        }
        
        try:
            logger.info(f"Calling Open-Meteo API for {date_str} at ({latitude}, {longitude})")
            response = requests.get(self.base_url, params=params, timeout=30)
            response.raise_for_status()
            
            data = response.json()
            
            if 'hourly' not in data:
                logger.error(f"No hourly data in API response for {date}")
                return {'error': 'No hourly data'}
            
            hourly = data['hourly']
            
            # Get closest hour to game time
            if len(hourly['time']) > game_hour:
                hour_idx = game_hour
            else:
                hour_idx = len(hourly['time']) - 1  # Use last available hour
            
            # Extract weather data for game time
            weather_data = {
                'temperature_f': self._safe_get_value(hourly['temperature_2m'], hour_idx),
                'humidity_pct': self._safe_get_value(hourly['relative_humidity_2m'], hour_idx),
                'precipitation_in': self._safe_get_value(hourly['precipitation'], hour_idx),
                'pressure_mb': self._safe_get_value(hourly['surface_pressure'], hour_idx),
                'wind_speed_mph': self._safe_get_value(hourly['wind_speed_10m'], hour_idx),
                'wind_direction_deg': self._safe_get_value(hourly['wind_direction_10m'], hour_idx)
            }
            
            # Add calculated/categorical fields
            weather_data.update(self._calculate_weather_categories(weather_data))
            
            logger.info(f"Successfully retrieved weather data: {weather_data['temperature_f']}°F, {weather_data['wind_speed_mph']} mph wind")
            return weather_data
            
        except requests.exceptions.RequestException as e:
            logger.error(f"API request failed: {e}")
            return {'error': str(e)}
        except Exception as e:
            logger.error(f"Error processing weather data: {e}")
            return {'error': str(e)}
    
    def _safe_get_value(self, data_list: List, index: int):
        """Safely get value from list with bounds checking"""
        try:
            if data_list and index < len(data_list):
                value = data_list[index]
                return None if value is None else round(value, 2)
            return None
        except (IndexError, TypeError):
            return None
    
    def _calculate_weather_categories(self, weather_data: Dict) -> Dict:
        """Calculate categorical weather fields"""
        categories = {}
        
        # Temperature categories
        temp = weather_data.get('temperature_f')
        if temp is not None:
            if temp < 20:
                categories['temperature_category'] = 'Very Cold'
            elif temp < 35:
                categories['temperature_category'] = 'Cold'
            elif temp < 50:
                categories['temperature_category'] = 'Cool'
            elif temp < 70:
                categories['temperature_category'] = 'Mild'
            elif temp < 85:
                categories['temperature_category'] = 'Warm'
            else:
                categories['temperature_category'] = 'Hot'
        
        # Wind categories and direction
        wind_speed = weather_data.get('wind_speed_mph', 0)
        if wind_speed < 5:
            categories['wind_category'] = 'Calm'
        elif wind_speed < 15:
            categories['wind_category'] = 'Light'
        elif wind_speed < 25:
            categories['wind_category'] = 'Moderate'
        elif wind_speed < 35:
            categories['wind_category'] = 'Strong'
        else:
            categories['wind_category'] = 'Very Strong'
        
        # Wind direction cardinal
        wind_dir = weather_data.get('wind_direction_deg')
        if wind_dir is not None:
            categories['wind_direction_cardinal'] = self._degrees_to_cardinal(wind_dir)
        
        # Precipitation type
        precip = weather_data.get('precipitation_in', 0)
        temp = weather_data.get('temperature_f', 50)
        
        if precip == 0:
            categories['precipitation_type'] = 'None'
        elif temp <= 32:
            categories['precipitation_type'] = 'Snow' if precip > 0.1 else 'Light Snow'
        elif precip <= 0.1:
            categories['precipitation_type'] = 'Light Rain'
        else:
            categories['precipitation_type'] = 'Heavy Rain'
        
        return categories
    
    def _degrees_to_cardinal(self, degrees: float) -> str:
        """Convert wind direction degrees to cardinal direction"""
        directions = ['N', 'NE', 'E', 'SE', 'S', 'SW', 'W', 'NW']
        idx = round(degrees / 45) % 8
        return directions[idx]
    
    def insert_weather_data(self, game_info: pd.Series, weather_data: Dict) -> bool:
        """Insert weather data into the gameweather table"""
        try:
            # Prepare the data for insertion matching your table structure
            insert_data = {
                'gamesummaryid': game_info['gamesummaryid'],
                'game_date': game_info['game_date'],
                'game_time': game_info['game_time'],
                'season': int(game_info['season']),
                'week': int(game_info['week']),
                'hometeamid': game_info['hometeamid'],
                'awayteamid': game_info['awayteamid'],
                **weather_data
            }
            
            # Remove any None values and convert to appropriate types
            clean_data = {}
            for key, value in insert_data.items():
                if value is not None:
                    if key in ['temperature_f', 'humidity_pct', 'pressure_mb', 
                              'wind_speed_mph', 'wind_direction_deg', 'season', 'week']:
                        clean_data[key] = int(float(value)) if value != '' else None
                    elif key == 'precipitation_in':
                        clean_data[key] = float(value) if value != '' else None
                    else:
                        clean_data[key] = value
            
            # Build INSERT statement with ON CONFLICT handling
            columns = list(clean_data.keys())
            placeholders = [f'%({col})s' for col in columns]
            
            insert_sql = f"""
            INSERT INTO stats.gameweather ({', '.join(columns)})
            VALUES ({', '.join(placeholders)})
            ON CONFLICT (gamesummaryid) DO UPDATE SET
                temperature_f = EXCLUDED.temperature_f,
                wind_speed_mph = EXCLUDED.wind_speed_mph,
                wind_direction_deg = EXCLUDED.wind_direction_deg,
                humidity_pct = EXCLUDED.humidity_pct,
                pressure_mb = EXCLUDED.pressure_mb,
                precipitation_in = EXCLUDED.precipitation_in,
                temperature_category = EXCLUDED.temperature_category,
                wind_category = EXCLUDED.wind_category,
                wind_direction_cardinal = EXCLUDED.wind_direction_cardinal,
                precipitation_type = EXCLUDED.precipitation_type
            """
            
            with self.engine.connect() as conn:
                conn.execute(text(insert_sql), clean_data)
                conn.commit()
            
            logger.info(f"Successfully inserted weather data for game {game_info['gamesummaryid']}")
            return True
            
        except Exception as e:
            logger.error(f"Error inserting weather data for game {game_info['gamesummaryid']}: {e}")
            return False

    def verify_weather_data(self):
        """Verify the inserted weather data"""
        try:
            query = """
            SELECT 
                COUNT(*) as total_records,
                COUNT(CASE WHEN temperature_f IS NOT NULL THEN 1 END) as with_temperature,
                AVG(temperature_f) as avg_temperature,
                AVG(wind_speed_mph) as avg_wind_speed,
                COUNT(DISTINCT temperature_category) as temp_categories,
                COUNT(DISTINCT wind_category) as wind_categories
            FROM stats.gameweather
            """
            
            df = execute_query(query)
            if df is not None and not df.empty:
                logger.info("Weather data verification:")
                for col in df.columns:
                    logger.info(f"  {col}: {df[col].iloc[0]}")
            
            # Sample recent records
            sample_query = """
            SELECT gamesummaryid, game_date, temperature_f, wind_speed_mph, 
                   temperature_category, wind_category, precipitation_type
            FROM stats.gameweather 
            ORDER BY game_date DESC 
            LIMIT 5
            """
            
            sample_df = execute_query(sample_query)
            if sample_df is not None and not sample_df.empty:
                logger.info("Sample recent weather records:")
                for _, row in sample_df.iterrows():
                    logger.info(f"  {row['gamesummaryid']}: {row['temperature_f']}°F, {row['wind_speed_mph']}mph, {row['temperature_category']}")
            
        except Exception as e:
            logger.error(f"Error verifying weather data: {e}")

def main():
    """Main execution function"""
    print("=== NFL Weather Data Backfill ===")
    print("This will populate your gameweather table with historical weather data")
    
    # Initialize backfill to get total count
    backfill = NFLWeatherBackfill()
    backfill.connect_database()
    
    # Show total games available
    total_games = backfill.get_total_game_count()
    print(f"\nTotal games available for weather backfill: {total_games}")
    
    # Get user preferences
    print("\nBackfill Options:")
    print("1. Process all games (may take a long time)")
    print("2. Process a specific number of games")
    print("3. Process games by date range")
    
    choice = input("Choose option (1, 2, or 3): ").strip()
    
    if choice == "1":
        limit = total_games
        delay = float(input("Delay between API calls in seconds (default 1.0): ") or "1.0")
        games_df = backfill.get_games_needing_weather(limit)
        
    elif choice == "2":
        try:
            limit = int(input(f"How many games to process (max {total_games}): "))
            delay = float(input("Delay between API calls in seconds (default 1.0): ") or "1.0")
            games_df = backfill.get_games_needing_weather(limit)
        except ValueError:
            print("Invalid input, using defaults")
            limit = 50
            delay = 1.0
            games_df = backfill.get_games_needing_weather(limit)
            
    elif choice == "3":
        start_date = input("Start date (YYYY-MM-DD, optional): ").strip() or None
        end_date = input("End date (YYYY-MM-DD, optional): ") or None
        limit = int(input("Maximum games to process (default 100): ") or "100")
        delay = float(input("Delay between API calls in seconds (default 1.0): ") or "1.0")
        games_df = backfill.get_games_by_date_range(start_date, end_date, limit)
        
    else:
        print("Invalid choice, using default settings")
        limit = 50
        delay = 1.0
        games_df = backfill.get_games_needing_weather(limit)
    
    if games_df.empty:
        print("No games found to process")
        return
        
    print(f"\nFound {len(games_df)} games to process")
    print(f"Estimated time: {(len(games_df) * delay) / 60:.1f} minutes")
    
    confirm = input("Continue? (y/n): ").strip().lower()
    if confirm != 'y':
        print("Cancelled")
        return
    
    try:
        # Process the games
        success_count = 0
        error_count = 0
        
        for idx, game in games_df.iterrows():
            try:
                print(f"Processing game {idx + 1}/{len(games_df)}: {game['gamesummaryid']} on {game['game_date']}")
                
                # Get weather data from API
                weather_data = backfill.get_weather_data(
                    game['latitude'], 
                    game['longitude'], 
                    game['game_date'], 
                    game['game_time']
                )
                
                if 'error' in weather_data:
                    print(f"  -> Weather API error: {weather_data['error']}")
                    error_count += 1
                    continue
                
                # Insert weather data into database
                if backfill.insert_weather_data(game, weather_data):
                    print(f"  -> Success: {weather_data.get('temperature_f', 'N/A')}°F, {weather_data.get('wind_speed_mph', 'N/A')} mph wind, {weather_data.get('temperature_category', 'N/A')}")
                    success_count += 1
                else:
                    error_count += 1
                
                # Rate limiting - be respectful to the API
                time.sleep(delay)
                
            except Exception as e:
                print(f"  -> Error processing game: {e}")
                error_count += 1
                continue
        
        print(f"\n✅ Weather backfill completed!")
        print(f"Successful: {success_count}")
        print(f"Errors: {error_count}")
        
        # Verify the data
        print("\n📊 Verifying data...")
        backfill.verify_weather_data()
        
    except Exception as e:
        print(f"❌ Error during backfill: {e}")

if __name__ == "__main__":
    main()