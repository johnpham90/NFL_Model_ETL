"""
NFL Historical Game Weather Data Gatherer
==========================================

This module retrieves historical weather data for completed NFL games using
the Open-Meteo Archive API. It stores weather conditions at game time in the
gameweather table.

Features:
    - Fetch weather data for games with stadium coordinates
    - Use neutral_site location when applicable (e.g., Super Bowl)
    - Handle both dome and outdoor stadiums
    - Cache API responses to reduce unnecessary calls
    - Convert WMO weather codes to readable descriptions
    - Find games missing weather data for batch processing

Weather Data Collected:
    - Temperature (Fahrenheit)
    - Humidity (%)
    - Wind speed and direction
    - Precipitation
    - Weather code (Clear, Cloudy, Rain, Snow, etc.)

Usage:
    gatherer = NFLStadiumDataGatherer()
    gatherer.connect_database()
    
    # Get games missing weather
    games = gatherer.get_games_missing_weather()
    
    # Fetch and store weather for each game
    for game in games:
        weather = gatherer.fetch_weather(game)
        gatherer.save_weather(weather)

API:
    Uses Open-Meteo Archive API (archive-api.open-meteo.com)
    Free tier with caching for efficiency.
"""

import pandas as pd
import logging
from datetime import datetime, timedelta
import time
import sys
import openmeteo_requests
import requests_cache
from retry_requests import retry
from sqlalchemy import text
import numpy as np

# Add parent directory to path for imports
sys.path.append("c:/NFL Predictive Model/ETL/NFL_Model_ETL/")
from Utilities.db_utilis import get_connection, execute_query

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class NFLStadiumDataGatherer:
    def __init__(self):
        """Initialize the data gatherer with Open-Meteo client"""
        self.engine = None
        
        # Setup Open-Meteo API client with cache and retry on error
        cache_session = requests_cache.CachedSession('.cache', expire_after=3600)  # 1 hour cache
        retry_session = retry(cache_session, retries=5, backoff_factor=0.2)
        self.openmeteo = openmeteo_requests.Client(session=retry_session)
        self.weather_api_url = "https://archive-api.open-meteo.com/v1/archive"
        
    def connect_database(self):
        """Establish database connection using your utility"""
        try:
            self.engine = get_connection()
            if self.engine is None:
                raise Exception("Failed to get database connection")
            logger.info("Connected to database")
        except Exception as e:
            logger.error(f"Database connection failed: {e}")
            raise
    
    def get_stadium_game_data(self, limit=None) -> pd.DataFrame:
        """
        Get games with stadium coordinates and game details
        Uses neutral_site when available, otherwise hometeamid
        """
        limit_clause = f"LIMIT {limit}" if limit else ""
        
        query = f"""
        SELECT 
            gs.gamesummaryid,
            gs.date,
            gs.game_time,
            gs.season,
            gs.week,
            gs.hometeamid,
            gs.awayteamid,
            gs.neutral_site,
            -- Stadium lookup logic: use neutral_site if available, otherwise hometeamid
            COALESCE(gs.neutral_site, gs.hometeamid) as stadium_team_id,
            ns.latitude,
            ns.longitude,
            ns.stadium_name,
            ns.city,
            ns.state,
            ns.dome,
            ns.elevation,
            ns.teamid as stadium_teamid
        FROM stats.gamesummary gs
        LEFT JOIN stats.nflstadiums ns 
            ON ns.teamid = COALESCE(gs.neutral_site, gs.hometeamid)
        WHERE gs.date IS NOT NULL
        AND ns.latitude IS NOT NULL
        AND ns.longitude IS NOT NULL
        ORDER BY gs.date DESC, gs.game_time
        {limit_clause}
        """
        
        try:
            df = execute_query(query)
            if df is not None and not df.empty:
                logger.info(f"Retrieved {len(df)} games with stadium data")
                return df
            else:
                logger.info("No games found with stadium data")
                return pd.DataFrame()
        except Exception as e:
            logger.error(f"Error getting stadium game data: {e}")
            return pd.DataFrame()
    
    def get_games_missing_weather(self, limit=None) -> pd.DataFrame:
        """
        Get games that don't have weather data yet
        """
        limit_clause = f"LIMIT {limit}" if limit else ""
        
        query = f"""
        SELECT 
            gs.gamesummaryid,
            gs.date,
            gs.game_time,
            gs.season,
            gs.week,
            gs.hometeamid,
            gs.awayteamid,
            gs.neutral_site,
            COALESCE(gs.neutral_site, gs.hometeamid) as stadium_team_id,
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
        WHERE gw.gamesummaryid IS NULL  -- No weather data exists
        AND gs.date IS NOT NULL
        AND ns.latitude IS NOT NULL
        AND ns.longitude IS NOT NULL
        ORDER BY gs.date DESC, gs.game_time
        {limit_clause}
        """
        
        try:
            df = execute_query(query)
            if df is not None and not df.empty:
                logger.info(f"Found {len(df)} games missing weather data")
                return df
            else:
                logger.info("No games found missing weather data")
                return pd.DataFrame()
        except Exception as e:
            logger.error(f"Error getting games missing weather: {e}")
            return pd.DataFrame()
    
    def get_specific_game_data(self, gamesummaryid: str) -> pd.DataFrame:
        """
        Get data for a specific game by gamesummaryid
        """
        query = f"""
        SELECT 
            gs.gamesummaryid,
            gs.date,
            gs.game_time,
            gs.season,
            gs.week,
            gs.hometeamid,
            gs.awayteamid,
            gs.neutral_site,
            COALESCE(gs.neutral_site, gs.hometeamid) as stadium_team_id,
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
        WHERE gs.gamesummaryid = '{gamesummaryid}'
        AND gs.date IS NOT NULL
        AND ns.latitude IS NOT NULL
        AND ns.longitude IS NOT NULL
        """
        
        try:
            df = execute_query(query)
            if df is not None and not df.empty:
                logger.info(f"Retrieved data for game: {gamesummaryid}")
                return df
            else:
                logger.info(f"No data found for game: {gamesummaryid}")
                return pd.DataFrame()
        except Exception as e:
            logger.error(f"Error getting data for game {gamesummaryid}: {e}")
            return pd.DataFrame()
    
    def get_weather_code_description(self, code):
        """Convert WMO weather code to human readable description"""
        if code is None:
            return "Unknown"
            
        weather_codes = {
            0: "Clear sky",
            1: "Mainly clear", 
            2: "Partly cloudy",
            3: "Overcast",
            45: "Fog",
            48: "Depositing rime fog",
            51: "Light drizzle",
            53: "Moderate drizzle", 
            55: "Dense drizzle",
            56: "Light freezing drizzle",
            57: "Dense freezing drizzle",
            61: "Slight rain",
            63: "Moderate rain",
            65: "Heavy rain",
            66: "Light freezing rain",
            67: "Heavy freezing rain",
            71: "Slight snow fall",
            73: "Moderate snow fall",
            75: "Heavy snow fall",
            77: "Snow grains",
            80: "Slight rain showers",
            81: "Moderate rain showers",
            82: "Violent rain showers",
            85: "Slight snow showers",
            86: "Heavy snow showers",
            95: "Thunderstorm",
            96: "Thunderstorm with slight hail",
            99: "Thunderstorm with heavy hail"
        }
        
        try:
            return weather_codes.get(int(code), f"Unknown ({code})")
        except (ValueError, TypeError):
            return "Unknown"
    
    def round_weather_values(self, weather_data):
        """Clean up weather data with proper rounding and NaN handling"""
        if isinstance(weather_data, dict):
            cleaned = {}
            for key, value in weather_data.items():
                # Better NaN/None checking that handles arrays properly
                if value is None:
                    cleaned[key] = None
                    continue
                
                # Check for pandas NA/NaN
                if pd.isna(value):
                    cleaned[key] = None
                    continue
                    
                # Check for numpy arrays and NaN values
                if hasattr(value, 'size'):  # It's a numpy array
                    if value.size == 0 or (value.size > 0 and np.isnan(value).any()):
                        cleaned[key] = None
                        continue
                elif isinstance(value, float) and np.isnan(value):
                    cleaned[key] = None
                    continue
                
                try:
                    if key == 'temperature_f':
                        cleaned[key] = round(float(value), 1)
                    elif key in ['wind_speed_mph']:
                        cleaned[key] = round(float(value), 1)
                    elif key in ['wind_direction_deg', 'humidity_pct']:
                        cleaned[key] = int(round(float(value), 0))
                    elif key == 'weather_code':
                        cleaned[key] = int(float(value))
                    elif key == 'pressure_mb':
                        cleaned[key] = round(float(value), 1)
                    elif key in ['precipitation_in', 'rain_in']:
                        cleaned[key] = round(float(value), 3)
                    elif key in ['snowfall_in', 'snow_depth_in']:
                        cleaned[key] = round(float(value), 2)
                    else:
                        cleaned[key] = value
                except (ValueError, TypeError):
                    # If conversion fails, set to None
                    cleaned[key] = None
                    
            return cleaned
        return weather_data
    
    def get_games_by_season(self, season, limit=None):
        """Get games missing weather data for a specific season"""
        limit_clause = f"LIMIT {limit}" if limit else ""
        
        query = f"""
        SELECT 
            gs.gamesummaryid,
            gs.date,
            gs.game_time,
            gs.season,
            gs.week,
            gs.hometeamid,
            gs.awayteamid,
            gs.neutral_site,
            COALESCE(gs.neutral_site, gs.hometeamid) as stadium_team_id,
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
        WHERE gw.gamesummaryid IS NULL  
        AND gs.season = {season}
        AND gs.date IS NOT NULL
        AND ns.latitude IS NOT NULL
        AND ns.longitude IS NOT NULL
        ORDER BY gs.week, gs.date, gs.game_time
        {limit_clause}
        """
        
        try:
            df = execute_query(query)
            if df is not None and not df.empty:
                logger.info(f"Found {len(df)} games in {season} season missing weather data")
                return df
            else:
                logger.info(f"No games found for {season} season missing weather data")
                return pd.DataFrame()
        except Exception as e:
            logger.error(f"Error getting games for season {season}: {e}")
            return pd.DataFrame()
    
    def analyze_data(self, df: pd.DataFrame):
        """
        Analyze the retrieved data and show summary information
        """
        if df.empty:
            logger.info("No data to analyze")
            return
        
        print(f"\n=== DATA ANALYSIS ===")
        print(f"Total games: {len(df)}")
        print(f"Date range: {df['date'].min()} to {df['date'].max()}")
        print(f"Seasons: {df['season'].min()} to {df['season'].max()}")
        
        # Stadium usage
        stadium_counts = df['stadium_name'].value_counts()
        print(f"\nTop 5 stadiums by game count:")
        print(stadium_counts.head())
        
        # Neutral site usage
        neutral_games = df[df['neutral_site'].notna()]
        print(f"\nNeutral site games: {len(neutral_games)}")
        if len(neutral_games) > 0:
            print("Neutral site stadiums:")
            print(neutral_games['stadium_name'].value_counts())
        
        # Dome vs outdoor
        dome_counts = df['dome'].value_counts()
        print(f"\nDome vs Outdoor:")
        print(dome_counts)
        
        # Show sample data
        print(f"\n=== SAMPLE DATA ===")
        sample_cols = ['gamesummaryid', 'date', 'game_time', 'stadium_name', 
                      'city', 'state', 'latitude', 'longitude', 'dome']
        print(df[sample_cols].head())
        
        return df
    
    def parse_game_time(self, game_time_str):
        """Parse game time string to hour (24-hour format)"""
        if not game_time_str or pd.isna(game_time_str):
            return 13  # Default 1 PM
            
        try:
            # Clean up the time string
            time_str = str(game_time_str).strip().lower()
            
            # Handle formats like "8:15pm", "1:00pm", etc.
            if 'pm' in time_str:
                hour = int(time_str.split(':')[0])
                if hour != 12:
                    hour += 12
            elif 'am' in time_str:
                hour = int(time_str.split(':')[0])
                if hour == 12:
                    hour = 0
            else:
                # Try to parse as 24-hour format
                hour = int(time_str.split(':')[0])
            
            return hour
        except:
            logger.warning(f"Could not parse game time: {game_time_str}, using 1 PM default")
            return 13
    
    def parse_game_date(self, date_str):
        """Parse game date to YYYY-MM-DD format"""
        try:
            if isinstance(date_str, str):
                # Handle formats like "Sep 9, 2024"
                if ',' in date_str:
                    game_date = datetime.strptime(date_str, '%b %d, %Y')
                else:
                    # Try YYYY-MM-DD format
                    game_date = datetime.strptime(date_str, '%Y-%m-%d')
            else:
                game_date = date_str
            
            return game_date.strftime('%Y-%m-%d')
        except Exception as e:
            logger.error(f"Error parsing date {date_str}: {e}")
            return None
    
    def get_weather_for_game(self, game_row, method='both'):
        """
        Get weather data for a specific game
        method: 'kickoff', 'game_average', or 'both'
        """
        try:
            # Parse game details
            game_date = self.parse_game_date(game_row['date'])
            kickoff_hour = self.parse_game_time(game_row['game_time'])
            
            if not game_date:
                return {'error': 'Invalid date format'}
            
            # Check if date is supported (2010+)
            if datetime.strptime(game_date, '%Y-%m-%d') < datetime(2010, 1, 1):
                return {'error': 'Date before 2010 not supported by Open-Meteo API'}
            
            # API parameters
            params = {
                "latitude": float(game_row['latitude']),
                "longitude": float(game_row['longitude']),
                "start_date": game_date,
                "end_date": game_date,
                "hourly": ["temperature_2m", "precipitation", "wind_speed_10m", 
                          "wind_direction_10m", "relative_humidity_2m", "rain", 
                          "snowfall", "snow_depth", "surface_pressure", "weather_code"],
                "timezone": "auto",
                "temperature_unit": "fahrenheit",
                "wind_speed_unit": "mph",
                "precipitation_unit": "inch"
            }
            
            logger.info(f"Getting weather for {game_row['gamesummaryid']} at {game_row['stadium_name']} ({game_date})")
            
            # Make API call
            responses = self.openmeteo.weather_api(self.weather_api_url, params=params)
            response = responses[0]
            
            # Process hourly data
            hourly = response.Hourly()
            
            # Create datetime index for hours
            hourly_times = pd.date_range(
                start=pd.to_datetime(hourly.Time(), unit="s", utc=True),
                end=pd.to_datetime(hourly.TimeEnd(), unit="s", utc=True),
                freq=pd.Timedelta(seconds=hourly.Interval()),
                inclusive="left"
            )
            
            # Convert to local time (the API should return local time due to timezone=auto)
            hourly_data = {
                'datetime': hourly_times,
                'temperature_2m': hourly.Variables(0).ValuesAsNumpy(),
                'precipitation': hourly.Variables(1).ValuesAsNumpy(),
                'wind_speed_10m': hourly.Variables(2).ValuesAsNumpy(),
                'wind_direction_10m': hourly.Variables(3).ValuesAsNumpy(),
                'relative_humidity_2m': hourly.Variables(4).ValuesAsNumpy(),
                'rain': hourly.Variables(5).ValuesAsNumpy(),
                'snowfall': hourly.Variables(6).ValuesAsNumpy(),
                'snow_depth': hourly.Variables(7).ValuesAsNumpy(),
                'surface_pressure': hourly.Variables(8).ValuesAsNumpy(),
                'weather_code': hourly.Variables(9).ValuesAsNumpy()
            }
            
            hourly_df = pd.DataFrame(hourly_data)
            
            # Extract kickoff hour data
            kickoff_data = None
            if kickoff_hour < len(hourly_df):
                kickoff_row = hourly_df.iloc[kickoff_hour]
                kickoff_data = {
                    'method': 'kickoff',
                    'temperature_f': kickoff_row['temperature_2m'],
                    'precipitation_in': kickoff_row['precipitation'],
                    'wind_speed_mph': kickoff_row['wind_speed_10m'],
                    'wind_direction_deg': kickoff_row['wind_direction_10m'],
                    'humidity_pct': kickoff_row['relative_humidity_2m'],
                    'pressure_mb': kickoff_row['surface_pressure'],
                    'rain_in': kickoff_row['rain'],
                    'snowfall_in': kickoff_row['snowfall'],
                    'snow_depth_in': kickoff_row['snow_depth'],
                    'weather_code': kickoff_row['weather_code'],
                    'hour_used': f"{kickoff_hour}:00"
                }

                # Clean up the values (this will handle NaN conversion)
                kickoff_data = self.round_weather_values(kickoff_data)
                kickoff_data['weather_description'] = self.get_weather_code_description(kickoff_data['weather_code']) if kickoff_data['weather_code'] is not None else "Unknown"
            
            # Extract 3-hour game average
            game_avg_data = None
            game_hours = list(range(kickoff_hour, min(kickoff_hour + 3, len(hourly_df))))
            
            if game_hours:
                game_slice = hourly_df.iloc[game_hours]
                game_avg_data = {
                    'method': 'game_average',
                    'temperature_f': game_slice['temperature_2m'].mean(),
                    'precipitation_in': game_slice['precipitation'].sum(),
                    'wind_speed_mph': game_slice['wind_speed_10m'].mean(),
                    'wind_direction_deg': game_slice['wind_direction_10m'].mean(),
                    'humidity_pct': game_slice['relative_humidity_2m'].mean(),
                    'pressure_mb': game_slice['surface_pressure'].mean(),
                    'rain_in': game_slice['rain'].sum(),
                    'snowfall_in': game_slice['snowfall'].sum(),
                    'snow_depth_in': game_slice['snow_depth'].mean(),
                    'weather_code': game_slice['weather_code'].max(),
                    'hours_used': f"{kickoff_hour}:00-{kickoff_hour+len(game_hours)-1}:00",
                    'hourly_breakdown': []
                }

                # Clean up the values
                game_avg_data = self.round_weather_values(game_avg_data)
                game_avg_data['weather_description'] = self.get_weather_code_description(game_avg_data['weather_code']) if game_avg_data['weather_code'] is not None else "Unknown"
                # Add hourly breakdown for comparison
                for i, hour_idx in enumerate(game_hours):
                    hour_row = hourly_df.iloc[hour_idx]
                    hour_data = {
                        'hour': f"{kickoff_hour + i}:00",
                        'temperature_f': hour_row['temperature_2m'],
                        'wind_speed_mph': hour_row['wind_speed_10m'],
                        'pressure_mb': hour_row['surface_pressure'],
                        'precipitation_in': hour_row['precipitation'],
                        'weather_code': hour_row['weather_code']
                    }
                    hour_data = self.round_weather_values(hour_data)
                    hour_data['weather_description'] = self.get_weather_code_description(hour_data['weather_code'])
                    game_avg_data['hourly_breakdown'].append(hour_data)
            
            # Return based on method requested
            result = {
                'game_info': {
                    'gamesummaryid': game_row['gamesummaryid'],
                    'date': game_row['date'],
                    'time': game_row['game_time'],
                    'stadium': game_row['stadium_name'],
                    'coordinates': f"({game_row['latitude']}, {game_row['longitude']})"
                }
            }
            
            if method in ['kickoff', 'both'] and kickoff_data:
                result['kickoff'] = kickoff_data
            
            if method in ['game_average', 'both'] and game_avg_data:
                result['game_average'] = game_avg_data
            
            return result
            
        except Exception as e:
            logger.error(f"Error getting weather for game {game_row['gamesummaryid']}: {e}")
            return {'error': str(e)}
    
    def insert_weather_data(self, game_row, weather_result):
        """Insert weather data into the gameweather table"""
        try:
            # Extract weather data
            kickoff = weather_result.get('kickoff', {})
            game_totals = weather_result.get('game_average', {})
            
            # Prepare the data for insertion - game info from gamesummary + weather from API
            insert_data = {
                # Game info from gamesummary table
                'gamesummaryid': game_row['gamesummaryid'],
                'game_date': self.parse_game_date(game_row['date']),
                'game_time': game_row['game_time'],
                'season': int(game_row['season']),
                'week': int(game_row['week']),
                'hometeamid': game_row['hometeamid'],
                'awayteamid': game_row['awayteamid'],
                
                # Kickoff weather from API
                'kickoff_temperature_f': kickoff.get('temperature_f'),
                'kickoff_wind_speed_mph': kickoff.get('wind_speed_mph'),
                'kickoff_wind_direction_deg': kickoff.get('wind_direction_deg'),
                'kickoff_humidity_pct': kickoff.get('humidity_pct'),
                'kickoff_pressure_mb': kickoff.get('pressure_mb'),
                'kickoff_precipitation_in': kickoff.get('precipitation_in'),
                'kickoff_weather_code': kickoff.get('weather_code'),
                'kickoff_weather_description': kickoff.get('weather_description'),
                
                # Game totals from API
                'game_total_precipitation_in': game_totals.get('precipitation_in'),
                'game_total_rain_in': game_totals.get('rain_in'),
                'game_total_snow_in': game_totals.get('snowfall_in'),
                'game_avg_pressure_mb': game_totals.get('pressure_mb'),
                'game_avg_wind_speed_mph': game_totals.get('wind_speed_mph'),
                'game_avg_wind_direction_deg': game_totals.get('wind_direction_deg')
            }
            
            # Remove None values and prepare for SQL
            clean_data = {k: v for k, v in insert_data.items() if v is not None}
            
            # Build INSERT statement
            columns = list(clean_data.keys())
            placeholders = [f':{col}' for col in columns]  # Use SQLAlchemy style parameters
            
            insert_sql = f"""
            INSERT INTO stats.gameweather ({', '.join(columns)})
            VALUES ({', '.join(placeholders)})
            ON CONFLICT (gamesummaryid) DO UPDATE SET
                kickoff_temperature_f = EXCLUDED.kickoff_temperature_f,
                kickoff_wind_speed_mph = EXCLUDED.kickoff_wind_speed_mph,
                kickoff_wind_direction_deg = EXCLUDED.kickoff_wind_direction_deg,
                kickoff_humidity_pct = EXCLUDED.kickoff_humidity_pct,
                kickoff_pressure_mb = EXCLUDED.kickoff_pressure_mb,
                kickoff_precipitation_in = EXCLUDED.kickoff_precipitation_in,
                kickoff_weather_code = EXCLUDED.kickoff_weather_code,
                kickoff_weather_description = EXCLUDED.kickoff_weather_description,
                game_total_precipitation_in = EXCLUDED.game_total_precipitation_in,
                game_total_rain_in = EXCLUDED.game_total_rain_in,
                game_total_snow_in = EXCLUDED.game_total_snow_in,
                game_avg_pressure_mb = EXCLUDED.game_avg_pressure_mb,
                game_avg_wind_speed_mph = EXCLUDED.game_avg_wind_speed_mph,
                game_avg_wind_direction_deg = EXCLUDED.game_avg_wind_direction_deg,
                updated_at = CURRENT_TIMESTAMP
            """
            
            # Execute the insert
            with self.engine.connect() as conn:
                result = conn.execute(text(insert_sql), clean_data)
                conn.commit()
            
            logger.info(f"✅ Successfully inserted weather data for {game_row['gamesummaryid']}")
            return True
            
        except Exception as e:
            logger.error(f"❌ Error inserting weather data for {game_row['gamesummaryid']}: {e}")
            return False
    
    def process_season_weather(self, season, limit=None, insert_to_db=True):
        """Process weather data for an entire season"""
        print(f"=== PROCESSING {season} SEASON WEATHER DATA ===")
        
        # Get games for the season
        games_df = self.get_games_by_season(season, limit=limit)
        
        if games_df.empty:
            print(f"No games found for {season} season")
            return 0, 0
        
        print(f"Found {len(games_df)} games to process for {season} season")
        if limit:
            print(f"Limited to first {limit} games")
        
        success_count = 0
        error_count = 0
        
        for idx, game in games_df.iterrows():
            try:
                # Get weather data
                weather_result = self.get_weather_for_game(game, method='both')
                
                if 'error' in weather_result:
                    print(f"❌ {game['gamesummaryid']}: {weather_result['error']}")
                    error_count += 1
                    continue
                
                # Insert to database if requested
                if insert_to_db:
                    if self.insert_weather_data(game, weather_result):
                        success_count += 1
                        if (idx + 1) % 10 == 0:  # Progress update every 10 games
                            print(f"✅ Processed {idx + 1}/{len(games_df)} games")
                    else:
                        error_count += 1
                else:
                    success_count += 1
                
                # Rate limiting
                time.sleep(1)
                
            except Exception as e:
                print(f"❌ Error processing {game['gamesummaryid']}: {e}")
                error_count += 1
                continue
        
        print(f"\n🏁 {season} season completed: {success_count} successful, {error_count} errors")
        return success_count, error_count
    
    def test_season_weather(self, season=2024, num_games=5):
        """Test weather retrieval for a specific season"""
        print(f"=== TESTING {season} SEASON WEATHER DATA ===\n")
        
        # Get games for the season
        games_df = self.get_games_by_season(season, limit=num_games)
        
        if games_df.empty:
            print(f"No games found for {season} season")
            return
        
        print(f"Season {season} Summary:")
        print(f"📊 Found {len(games_df)} games (showing first {num_games})")
        print(f"📅 Week range: {games_df['week'].min()} to {games_df['week'].max()}")
        print(f"🏟️  Stadiums: {games_df['stadium_name'].nunique()} unique venues")
        
        for idx, game in games_df.iterrows():
            print(f"\n{'='*60}")
            weather_result = self.get_weather_for_game(game, method='both')
            
            if 'error' in weather_result:
                print(f"❌ Error: {weather_result['error']}")
                continue
            
            # Print game info
            info = weather_result['game_info']
            print(f"🏈 Game: {info['gamesummaryid']} (Week {game['week']})")
            print(f"📅 Date/Time: {info['date']} at {info['time']}")
            print(f"🏠 {game['hometeamid']} vs {game['awayteamid']}")
            
            # Print weather data (formatted cleanly now)
            if 'kickoff' in weather_result:
                ko = weather_result['kickoff']
                print(f"\n⏰ KICKOFF WEATHER ({ko['hour_used']}):")
                print(f"   🌡️  Temperature: {ko['temperature_f']}°F")
                print(f"   💨 Wind: {ko['wind_speed_mph']} mph @ {ko['wind_direction_deg']}°")
                print(f"   💧 Humidity: {ko['humidity_pct']}%")
                print(f"   🏔️  Pressure: {ko['pressure_mb']} mb")
                print(f"   🌧️  Precipitation: {ko['precipitation_in']}\" | Rain: {ko['rain_in']}\"")
                print(f"   ❄️  Snow: {ko['snowfall_in']}\" (depth: {ko['snow_depth_in']}\")") 
                print(f"   🌤️  Conditions: {ko['weather_description']} (code: {ko['weather_code']})")
            
            # Show game total precipitation (our hybrid approach)
            if 'game_average' in weather_result:
                ga = weather_result['game_average']
                print(f"\n🎮 GAME TOTALS ({ga['hours_used']}):")
                print(f"   🌧️  Total Game Precipitation: {ga['precipitation_in']}\"")
                print(f"   🌧️  Total Game Rain: {ga['rain_in']}\"")
                print(f"   ❄️  Total Game Snow: {ga['snowfall_in']}\"")
                print(f"   🏔️  Average Pressure: {ga['pressure_mb']} mb")
                if ga['weather_code'] != weather_result['kickoff']['weather_code']:
                    print(f"   ⚠️  Weather changed during game: {ga['weather_description']}")
            
            time.sleep(1)  # Be respectful to API

def main():
    """Main function for NFL weather data backfill"""
    print("=== NFL Weather Data Backfill Tool ===")
    
    # Initialize gatherer
    gatherer = NFLStadiumDataGatherer()
    gatherer.connect_database()
    
    # Configuration - Set your season here
    SEASON_TO_PROCESS = 2025  # Change this to process different seasons
    LIMIT_GAMES = None        # Set to number to limit games, or None for all games
    
    print(f"\nProcessing season: {SEASON_TO_PROCESS}")
    if LIMIT_GAMES:
        print(f"Limited to: {LIMIT_GAMES} games")
    
    # Process the season
    success_count, error_count = gatherer.process_season_weather(
        season=SEASON_TO_PROCESS, 
        limit=LIMIT_GAMES, 
        insert_to_db=True
    )
    
    print(f"\n=== BACKFILL SUMMARY ===")
    print(f"Season: {SEASON_TO_PROCESS}")
    print(f"✅ Successful: {success_count}")
    print(f"❌ Errors: {error_count}")
    print(f"📊 Success Rate: {(success_count/(success_count+error_count)*100):.1f}%" if (success_count + error_count) > 0 else "N/A")
    
    if success_count > 0:
        print(f"\n🎉 Weather data successfully added to stats.gameweather table!")
        print(f"💡 To process another season, change SEASON_TO_PROCESS and run again")
    
    # Quick verification query
    try:
        print(f"\n🔍 Verifying inserted data...")
        verify_query = f"""
        SELECT COUNT(*) as total_records 
        FROM stats.gameweather 
        WHERE season = {SEASON_TO_PROCESS}
        """
        result = execute_query(verify_query)
        if result is not None and not result.empty:
            total = result['total_records'].iloc[0]
            print(f"✅ Found {total} weather records for {SEASON_TO_PROCESS} season in database")
    except Exception as e:
        print(f"⚠️ Could not verify data: {e}")

if __name__ == "__main__":
    main()