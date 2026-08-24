"""
NFL Current Season Weather Forecast Tool
=========================================

This module fetches weather forecast data for upcoming NFL games in the current
season using the Open-Meteo API. It retrieves weather conditions expected at
game time for each stadium location.

Features:
    - Auto-detect current NFL week based on upcoming games
    - Fetch weather forecasts for specific weeks or date ranges
    - Handle dome stadiums appropriately
    - Cache API responses to reduce unnecessary calls
    - Convert WMO weather codes to human-readable descriptions

Usage:
    weather_tool = NFLCurrentSeasonWeather()
    weather_tool.connect_database()
    
    # Get games for current week
    weeks = weather_tool.get_current_nfl_week(season=2025)
    games = weather_tool.get_games_for_week(season=2025, weeks=weeks)

Dependencies:
    - openmeteo_requests: Open-Meteo API client
    - requests_cache: Caching for API responses
    - retry_requests: Automatic retry logic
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

# Add parent directory to path for imports
sys.path.append("c:/NFL Predictive Model/ETL/NFL_Model_ETL/")
from Utilities.db_utilis import get_connection, execute_query

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class NFLCurrentSeasonWeather:
    def __init__(self):
        """Initialize the current season weather forecast tool"""
        self.engine = None
        
        # Setup Open-Meteo API client with cache and retry on error
        cache_session = requests_cache.CachedSession('.cache', expire_after=1800)  # 30 min cache for forecasts
        retry_session = retry(cache_session, retries=5, backoff_factor=0.2)
        self.openmeteo = openmeteo_requests.Client(session=retry_session)
        self.forecast_api_url = "https://api.open-meteo.com/v1/forecast"
        
    def connect_database(self):
        """Establish database connection"""
        try:
            self.engine = get_connection()
            if self.engine is None:
                raise Exception("Failed to get database connection")
            logger.info("Connected to database")
        except Exception as e:
            logger.error(f"Database connection failed: {e}")
            raise

    def get_current_nfl_week(self, season=2025, days_ahead=7):
        """Auto-detect current NFL week based on upcoming games"""
        query = f"""
        SELECT DISTINCT cs.week, cs.date
        FROM stats.currentseasonschedule cs
        WHERE cs.season = '{season}'
        AND cs.date BETWEEN CURRENT_DATE AND CURRENT_DATE + INTERVAL '{days_ahead} days'
        ORDER BY cs.week, cs.date
        """
        
        try:
            df = execute_query(query)
            if df is not None and not df.empty:
                weeks = sorted(df['week'].unique())
                logger.info(f"Auto-detected NFL weeks: {weeks}")
                return weeks
            else:
                logger.info("No upcoming games found in next 7 days")
                return []
        except Exception as e:
            logger.error(f"Error detecting current NFL week: {e}")
            return []
    
    def get_games_for_week(self, season=2025, weeks=None, days_ahead=None):
        """Get games for specific week(s) or upcoming days"""
        
        if weeks:
            # Get specific week(s)
            week_filter = f"AND cs.week IN ({','.join(map(str, weeks))})"
            logger.info(f"Getting games for week(s): {weeks}")
        elif days_ahead:
            # Get games in next X days
            week_filter = f"AND cs.date BETWEEN CURRENT_DATE AND CURRENT_DATE + INTERVAL '{days_ahead} days'"
            logger.info(f"Getting games in next {days_ahead} days")
        else:
            logger.error("Must specify either weeks or days_ahead")
            return pd.DataFrame()
        
        query = f"""
        SELECT 
            cs.gamesummaryid,
            cs.date,
            cs.time,
            cs.season,
            cs.week,
            cs.day,
            cs.hometeamid,
            cs.awayteamid,
            cs.neutral_site,
            COALESCE(cs.neutral_site, cs.hometeamid) as stadium_team_id,
            ns.latitude,
            ns.longitude,
            ns.stadium_name,
            ns.city,
            ns.state,
            ns.dome,
            ns.elevation
        FROM stats.currentseasonschedule cs
        LEFT JOIN stats.nflstadiums ns 
            ON ns.teamid = COALESCE(cs.neutral_site, cs.hometeamid)
        WHERE cs.season = '{season}'
        {week_filter}
        AND ns.latitude IS NOT NULL
        AND ns.longitude IS NOT NULL
        ORDER BY cs.week, cs.date, cs.time
        """
        
        try:
            df = execute_query(query)
            if df is not None and not df.empty:
                logger.info(f"Found {len(df)} games to process")
                return df
            else:
                logger.info("No games found matching criteria")
                return pd.DataFrame()
        except Exception as e:
            logger.error(f"Error getting games: {e}")
            return pd.DataFrame()
    
    def preview_games(self, games_df):
        """Preview games that will be processed"""
        if games_df.empty:
            print("No games to preview")
            return
        
        print(f"\n=== GAMES TO PROCESS ===")
        print(f"Total games: {len(games_df)}")
        
        # Group by week
        for week in sorted(games_df['week'].unique()):
            week_games = games_df[games_df['week'] == week]
            print(f"\nWeek {week}: {len(week_games)} games")
            
            for _, game in week_games.iterrows():
                date_str = pd.to_datetime(game['date']).strftime('%a %b %d')
                print(f"  {game['day']} {date_str}: {game['awayteamid']} @ {game['hometeamid']} - {game['stadium_name']}")
    
    def get_weather_code_description(self, code):
        """Convert WMO weather code to human readable description"""
        weather_codes = {
            0: "Clear sky", 1: "Mainly clear", 2: "Partly cloudy", 3: "Overcast",
            45: "Fog", 48: "Depositing rime fog", 51: "Light drizzle", 53: "Moderate drizzle", 
            55: "Dense drizzle", 56: "Light freezing drizzle", 57: "Dense freezing drizzle",
            61: "Slight rain", 63: "Moderate rain", 65: "Heavy rain", 66: "Light freezing rain",
            67: "Heavy freezing rain", 71: "Slight snow fall", 73: "Moderate snow fall",
            75: "Heavy snow fall", 77: "Snow grains", 80: "Slight rain showers",
            81: "Moderate rain showers", 82: "Violent rain showers", 85: "Slight snow showers",
            86: "Heavy snow showers", 95: "Thunderstorm", 96: "Thunderstorm with slight hail",
            99: "Thunderstorm with heavy hail"
        }
        return weather_codes.get(int(code), f"Unknown ({code})")
    
    def round_weather_values(self, weather_data):
        """Clean up weather data with proper rounding"""
        if isinstance(weather_data, dict):
            cleaned = {}
            for key, value in weather_data.items():
                if key == 'temperature_f':
                    cleaned[key] = round(float(value), 1) if value is not None else None
                elif key in ['wind_speed_mph']:
                    cleaned[key] = round(float(value), 1) if value is not None else None
                elif key in ['wind_direction_deg', 'humidity_pct']:
                    cleaned[key] = int(round(float(value), 0)) if value is not None else None
                elif key == 'weather_code':
                    cleaned[key] = int(float(value)) if value is not None else None
                elif key == 'pressure_mb':
                    cleaned[key] = round(float(value), 1) if value is not None else None
                elif key in ['precipitation_in', 'rain_in']:
                    cleaned[key] = round(float(value), 3) if value is not None else None
                elif key in ['snowfall_in', 'snow_depth_in']:
                    cleaned[key] = round(float(value), 2) if value is not None else None
                else:
                    cleaned[key] = value
            return cleaned
        return weather_data
    
    def parse_game_time(self, game_time_str):
        """Parse game time string to hour (24-hour format)"""
        if not game_time_str or pd.isna(game_time_str):
            return 13  # Default 1 PM
            
        try:
            # Handle time format like "20:20:00"
            if isinstance(game_time_str, str):
                if ':' in game_time_str:
                    hour = int(game_time_str.split(':')[0])
                    return hour
            return 13
        except:
            logger.warning(f"Could not parse game time: {game_time_str}, using 1 PM default")
            return 13
    
    def get_forecast_weather_for_game(self, game_row):
        """Get forecast weather data for a specific game"""
        try:
            # Parse game details
            game_date = pd.to_datetime(game_row['date']).strftime('%Y-%m-%d')
            kickoff_hour = self.parse_game_time(game_row['time'])
            
            # Check if game is in the future (forecasts only work for future dates)
            game_datetime = datetime.strptime(game_date, '%Y-%m-%d')
            
            # FIX: Compare datetime objects consistently
            if game_datetime.date() < datetime.now().date():  # Convert both to date objects
                return {'error': 'Game date is in the past - use historical weather API'}
            
            # API parameters for forecast
            params = {
                "latitude": float(game_row['latitude']),
                "longitude": float(game_row['longitude']),
                "forecast_days": 16,  # Get up to 16 days forecast
                "hourly": ["temperature_2m", "precipitation", "wind_speed_10m", 
                          "wind_direction_10m", "relative_humidity_2m", "rain", 
                          "snowfall", "snow_depth", "surface_pressure", "weather_code"],
                "timezone": "auto",
                "temperature_unit": "fahrenheit",
                "wind_speed_unit": "mph",
                "precipitation_unit": "inch"
            }
            
            logger.info(f"Getting forecast for {game_row['gamesummaryid']} at {game_row['stadium_name']} ({game_date})")
            
            # Make API call
            responses = self.openmeteo.weather_api(self.forecast_api_url, params=params)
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
            
            # Convert to local time and create DataFrame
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
            
            # Find the game date and time in the forecast data
            game_target = pd.to_datetime(f"{game_date} {kickoff_hour:02d}:00:00")
            
            # Make game_target timezone-aware to match forecast data
            forecast_tz = hourly_df['datetime'].iloc[0].tz
            if forecast_tz:
                game_target = game_target.replace(tzinfo=forecast_tz)
            
            # Find closest forecast time to game time
            time_diffs = abs(hourly_df['datetime'] - game_target)
            closest_idx = time_diffs.idxmin()
            
            # Extract kickoff hour data
            kickoff_row = hourly_df.iloc[closest_idx]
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
                'forecast_hour': hourly_df.iloc[closest_idx]['datetime']
            }
            
            # Clean up the values
            kickoff_data = self.round_weather_values(kickoff_data)
            kickoff_data['weather_description'] = self.get_weather_code_description(kickoff_data['weather_code'])
            
            # Extract 3-hour game forecast (kickoff + 2 hours)
            game_hours_idx = [closest_idx, closest_idx + 1, closest_idx + 2]
            game_hours_idx = [i for i in game_hours_idx if i < len(hourly_df)]  # Stay within bounds
            
            if game_hours_idx:
                game_slice = hourly_df.iloc[game_hours_idx]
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
                    'hours_forecasted': len(game_hours_idx)
                }
                
                # Clean up the values
                game_avg_data = self.round_weather_values(game_avg_data)
                game_avg_data['weather_description'] = self.get_weather_code_description(game_avg_data['weather_code'])
            else:
                game_avg_data = None
            
            # Return result
            result = {
                'game_info': {
                    'gamesummaryid': game_row['gamesummaryid'],
                    'date': game_row['date'],
                    'time': game_row['time'],
                    'stadium': game_row['stadium_name'],
                    'coordinates': f"({game_row['latitude']}, {game_row['longitude']})"
                },
                'kickoff': kickoff_data
            }
            
            if game_avg_data:
                result['game_average'] = game_avg_data
            
            return result
            
        except Exception as e:
            logger.error(f"Error getting forecast for game {game_row['gamesummaryid']}: {e}")
            return {'error': str(e)}
    
    def insert_forecast_weather_data(self, game_row, weather_result):
        """Insert forecast weather data into currentseasonschedule table"""
        try:
            # Extract weather data
            kickoff = weather_result.get('kickoff', {})
            game_totals = weather_result.get('game_average', {})
            
            # Prepare the data for insertion
            insert_data = {
                # Game info from currentseasonschedule table
                'gamesummaryid': game_row['gamesummaryid'],
                
                # Kickoff weather from forecast API
                'kickoff_temperature_f': kickoff.get('temperature_f'),
                'kickoff_wind_speed_mph': kickoff.get('wind_speed_mph'),
                'kickoff_wind_direction_deg': kickoff.get('wind_direction_deg'),
                'kickoff_humidity_pct': kickoff.get('humidity_pct'),
                'kickoff_pressure_mb': kickoff.get('pressure_mb'),
                'kickoff_precipitation_in': kickoff.get('precipitation_in'),
                'kickoff_weather_code': kickoff.get('weather_code'),
                'kickoff_weather_description': kickoff.get('weather_description'),
                
                # Game totals from forecast API
                'game_total_precipitation_in': game_totals.get('precipitation_in'),
                'game_total_rain_in': game_totals.get('rain_in'),
                'game_total_snow_in': game_totals.get('snowfall_in'),
                'game_avg_pressure_mb': game_totals.get('pressure_mb'),
                'game_avg_wind_speed_mph': game_totals.get('wind_speed_mph'),
                'game_avg_wind_direction_deg': game_totals.get('wind_direction_deg'),
                
                
            }
            
            # Remove None values and prepare for SQL
            clean_data = {k: v for k, v in insert_data.items() if v is not None}
            
            # Build UPDATE statement (update existing rows, don't insert new ones)
            set_clauses = [f"{col} = :{col}" for col in clean_data.keys() if col != 'gamesummaryid']
            
            update_sql = f"""
            UPDATE stats.currentseasonschedule 
            SET {', '.join(set_clauses)}
            WHERE gamesummaryid = :gamesummaryid
            """
            
            # Execute the update
            with self.engine.connect() as conn:
                result = conn.execute(text(update_sql), clean_data)
                conn.commit()
            
            logger.info(f"✅ Successfully updated forecast weather for {game_row['gamesummaryid']}")
            return True
            
        except Exception as e:
            logger.error(f"❌ Error updating forecast weather for {game_row['gamesummaryid']}: {e}")
            return False
    
    def process_current_week_weather(self, season=2025, weeks=None, days_ahead=None, force_update=True):
        """Process forecast weather for current week games"""
        print(f"=== PROCESSING {season} SEASON FORECAST WEATHER ===")
        
        # Get games to process
        games_df = self.get_games_for_week(season=season, weeks=weeks, days_ahead=days_ahead)
        
        if games_df.empty:
            print("No games found to process")
            return 0, 0
        
        # Preview games
        self.preview_games(games_df)
        
        # Ask for confirmation
        if not force_update:
            proceed = input(f"\nProcess forecast weather for these {len(games_df)} games? (y/n): ")
            if proceed.lower() != 'y':
                print("Operation cancelled")
                return 0, 0
        
        print(f"\nProcessing forecast weather for {len(games_df)} games...")
        
        success_count = 0
        error_count = 0
        
        for idx, game in games_df.iterrows():
            try:
                # Get forecast weather data
                weather_result = self.get_forecast_weather_for_game(game)
                
                if 'error' in weather_result:
                    print(f"❌ {game['gamesummaryid']}: {weather_result['error']}")
                    error_count += 1
                    continue
                
                # Insert forecast data
                if self.insert_forecast_weather_data(game, weather_result):
                    success_count += 1
                    if (idx + 1) % 5 == 0:  # Progress update every 5 games
                        print(f"✅ Processed {idx + 1}/{len(games_df)} games")
                else:
                    error_count += 1
                
                # Rate limiting
                time.sleep(1)
                
            except Exception as e:
                print(f"❌ Error processing {game['gamesummaryid']}: {e}")
                error_count += 1
                continue
        
        print(f"\n🏁 Forecast processing completed: {success_count} successful, {error_count} errors")
        return success_count, error_count

def main():
    """Main function for current season forecast weather"""
    print("=== NFL Current Season Weather Forecast Tool ===")
    
    # Initialize forecast tool
    forecast_tool = NFLCurrentSeasonWeather()
    forecast_tool.connect_database()
    
    # Configuration
    SEASON = 2025
    AUTO_DETECT = True      # Auto-detect current week
    MANUAL_WEEKS = None     # Set to [17, 18] for manual week selection
    DAYS_AHEAD = 7          # Look ahead 7 days when auto-detecting
    
    print(f"\nSeason: {SEASON}")
    
    if AUTO_DETECT:
        # Auto-detect current NFL week
        current_weeks = forecast_tool.get_current_nfl_week(season=SEASON, days_ahead=DAYS_AHEAD)
        
        if current_weeks:
            print(f"Auto-detected weeks: {current_weeks}")
            success_count, error_count = forecast_tool.process_current_week_weather(
                season=SEASON, 
                weeks=current_weeks, 
                force_update=True
            )
        else:
            print("No upcoming games found - try increasing DAYS_AHEAD or check schedule")
            return
    else:
        # Manual week selection
        if MANUAL_WEEKS:
            print(f"Manual weeks: {MANUAL_WEEKS}")
            success_count, error_count = forecast_tool.process_current_week_weather(
                season=SEASON, 
                weeks=MANUAL_WEEKS, 
                force_update=True
            )
        else:
            print("Set MANUAL_WEEKS or enable AUTO_DETECT")
            return
    
    # Summary
    print(f"\n=== FORECAST SUMMARY ===")
    print(f"Season: {SEASON}")
    print(f"✅ Successful: {success_count}")
    print(f"❌ Errors: {error_count}")
    if (success_count + error_count) > 0:
        print(f"📊 Success Rate: {(success_count/(success_count+error_count)*100):.1f}%")
    
    if success_count > 0:
        print(f"\n🎉 Forecast weather data updated in stats.currentseasonschedule!")

if __name__ == "__main__":
    main()