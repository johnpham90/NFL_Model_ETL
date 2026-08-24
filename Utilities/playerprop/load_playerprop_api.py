"""
Player Props CSV to Database Loader
====================================

This module loads player prop betting data from CSV files into the PostgreSQL
database. It handles column mapping, team name normalization, and data validation.

Features:
    - Load and transform CSV data to match database schema
    - Map full team names to 3-letter database codes
    - Convert week formats ("Week 1" -> 1)
    - Generate gamesummaryid for linking to game data
    - Add season field automatically
    - Support for regular season and playoff weeks

Column Mappings:
    - week -> week (parsed from "Week X" format)
    - home_team -> hometeamid (team code)
    - away_team -> awayteamid (team code)
    - player -> player
    - betting_event -> betting_event
    - prop_line -> prop_line
    - over_price -> over_odds
    - under_price -> under_odds

Usage:
    loader = CSVToDBLoader(connection_string, season="2025")
    df = loader.load_and_transform_csv("path/to/props.csv")
    loader.insert_to_database(df, "stats.playerpropline")
"""

import pandas as pd
import sqlalchemy as sa
from sqlalchemy import create_engine, inspect
import logging
from typing import Optional
from Utilities.db_utilis import DATABASE_URL

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class CSVToDBLoader:
    """
    A class to load CSV data into a database table with column mapping.
    """
    
    def __init__(self, connection_string: str, season: str = "2025"):
        """
        Initialize the loader with database connection.
        
        Args:
            connection_string: Database connection string
            season: Season value to add to all records (default: "2024")
            Examples:
                PostgreSQL: "postgresql://user:password@localhost:5432/dbname"
                MySQL: "mysql+pymysql://user:password@localhost:3306/dbname"
                SQLite: "sqlite:///path/to/database.db"
                SQL Server: "mssql+pyodbc://user:password@server/database?driver=ODBC+Driver+17+for+SQL+Server"
        """
        self.engine = create_engine(connection_string)
        self.season = season
        
        # Define column mapping from CSV to database
        self.column_mapping = {
            'week': 'week',
            'event_id': 'event_id',  # Fixed the typo
            'home_team': 'hometeamid',
            'away_team': 'awayteamid',
            'betting_event': 'betting_event',
            'player': 'player',
            'prop_line': 'prop_line',
            'over_price': 'over_odds',
            'under_price': 'under_odds'
        }
        
        # NFL team name to code mapping
        self.team_mapping = {
            'Arizona Cardinals': 'ARI',
            'Atlanta Falcons': 'ATL',
            'Baltimore Ravens': 'BAL',
            'Buffalo Bills': 'BUF',
            'Carolina Panthers': 'CAR',
            'Chicago Bears': 'CHI',
            'Cincinnati Bengals': 'CIN',
            'Cleveland Browns': 'CLE',
            'Dallas Cowboys': 'DAL',
            'Denver Broncos': 'DEN',
            'Detroit Lions': 'DET',
            'Houston Texans': 'HOU',
            'Jacksonville Jaguars': 'JAX',
            'Los Angeles Rams': 'LAR',
            'Miami Dolphins': 'MIA',
            'Minnesota Vikings': 'MIN',
            'New York Giants': 'NYG',
            'New York Jets': 'NYJ',
            'Philadelphia Eagles': 'PHI',
            'Pittsburgh Steelers': 'PIT',
            'Seattle Seahawks': 'SEA',
            'Tennessee Titans': 'TEN',
            'Indianapolis Colts': 'IND',
            'Green Bay Packers': 'GNB',
            'Tampa Bay Buccaneers': 'TAM',
            'New England Patriots': 'NWE',
            'Kansas City Chiefs': 'KAN',
            'New Orleans Saints': 'NOR',
            'San Francisco 49ers': 'SFO',
            'Las Vegas Raiders': 'LVR',
            'Washington Commanders': 'WAS',
            'Los Angeles Chargers': 'LAC'
        }
    
    def load_and_transform_csv(self, csv_file_path: str) -> pd.DataFrame:
        """
        Load CSV file and apply column transformations.
        
        Args:
            csv_file_path: Path to the CSV file
            
        Returns:
            Transformed DataFrame
        """
        try:
            # Load CSV file
            logger.info(f"Loading CSV file: {csv_file_path}")
            df = pd.read_csv(csv_file_path)
            logger.info(f"Loaded {len(df)} rows from CSV")
            
            # Check if all required columns exist
            missing_cols = set(self.column_mapping.keys()) - set(df.columns)
            if missing_cols:
                raise ValueError(f"Missing required columns in CSV: {missing_cols}")
            
            # Select only the columns we need and rename them
            df_transformed = df[list(self.column_mapping.keys())].copy()
            df_transformed = df_transformed.rename(columns=self.column_mapping)
            
            # Data cleaning and validation
            df_transformed = self._clean_data(df_transformed)
            
            logger.info(f"Transformed data ready: {len(df_transformed)} rows")
            return df_transformed
            
        except Exception as e:
            logger.error(f"Error loading/transforming CSV: {str(e)}")
            raise
    
    def _clean_data(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Clean and validate the data.
        
        Args:
            df: DataFrame to clean
            
        Returns:
            Cleaned DataFrame
        """
        # Remove any completely empty rows
        df = df.dropna(how='all')
        
        # Convert team names to codes for hometeamid and awayteamid
        df = self._convert_team_names(df)
        
        # Convert week field from "Week 1" format to just the number
        df = self._convert_week_field(df)
        
        # Add hardcoded season field
        df = self._add_season_field(df)
        
        # Generate gamesummary field
        df = self._generate_gamesummaryid(df)
        
        # Convert numeric columns
        numeric_columns = ['week', 'over_odds', 'under_odds', 'prop_line']
        for col in numeric_columns:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')
        
        # Strip whitespace from string columns
        string_columns = ['event_id', 'hometeamid', 'awayteamid', 'betting_event', 'player']
        for col in string_columns:
            if col in df.columns:
                df[col] = df[col].astype(str).str.strip()
        
        # Log any rows with null values
        null_counts = df.isnull().sum()
        if null_counts.any():
            logger.warning(f"Null values found:\n{null_counts[null_counts > 0]}")
        
        return df
    
    def _convert_team_names(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Convert team names to 3-letter codes for hometeamid and awayteamid columns.
        
        Args:
            df: DataFrame with team names
            
        Returns:
            DataFrame with team codes
        """
        # Convert home team names to codes
        if 'hometeamid' in df.columns:
            # Store original values before mapping for error checking
            original_home_teams = df['hometeamid'].copy()
            df['hometeamid'] = df['hometeamid'].map(self.team_mapping)
            
            # Check for unmapped teams using original values
            unmapped_mask = df['hometeamid'].isnull() & original_home_teams.notna()
            if unmapped_mask.any():
                unmapped_home = original_home_teams[unmapped_mask].unique()
                logger.warning(f"Unmapped home teams found: {unmapped_home}")
        
        # Convert away team names to codes
        if 'awayteamid' in df.columns:
            # Store original values before mapping for error checking
            original_away_teams = df['awayteamid'].copy()
            df['awayteamid'] = df['awayteamid'].map(self.team_mapping)
            
            # Check for unmapped teams using original values
            unmapped_mask = df['awayteamid'].isnull() & original_away_teams.notna()
            if unmapped_mask.any():
                unmapped_away = original_away_teams[unmapped_mask].unique()
                logger.warning(f"Unmapped away teams found: {unmapped_away}")
        
        return df
    
    def _convert_week_field(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Convert week field from "Week 1" format to just the number.
        Also handles playoff weeks: Wild Card=19, Divisional=20, Conference=21, Super Bowl=22
        
        Args:
            df: DataFrame with week field
            
        Returns:
            DataFrame with numeric week values
        """
        if 'week' in df.columns:
            # Store original values for error reporting
            original_week_values = df['week'].copy()
            
            # Create a copy to work with
            week_series = df['week'].astype(str).str.strip()
            
            # Define playoff week mappings
            playoff_mappings = {
                'wild card': 19,
                'wildcard': 19,
                'wild-card': 19,
                'divisional': 20,
                'conference': 21,
                'super bowl': 22,
                'superbowl': 22,
                'super-bowl': 22
            }
            
            # Convert to lowercase for case-insensitive matching
            week_lower = week_series.str.lower()
            
            # Initialize result series
            result_week = pd.Series(index=df.index, dtype='object')
            
            # Handle playoff weeks first
            for playoff_name, week_num in playoff_mappings.items():
                mask = week_lower.str.contains(playoff_name, na=False)
                result_week.loc[mask] = week_num
                if mask.any():
                    logger.info(f"Converted {mask.sum()} '{playoff_name}' entries to week {week_num}")
            
            # Handle regular weeks (extract numbers) for non-playoff entries
            regular_week_mask = result_week.isnull()
            if regular_week_mask.any():
                # Extract numbers from strings like "Week 1", "week 1", "1", etc.
                extracted_numbers = week_series[regular_week_mask].str.extract(r'(\d+)')[0]
                result_week.loc[regular_week_mask] = extracted_numbers
            
            # Update the dataframe
            df['week'] = result_week
            
            # Log any rows where week extraction failed using original values
            failed_extractions = df[df['week'].isnull()]
            if len(failed_extractions) > 0:
                original_failed_values = original_week_values[failed_extractions.index].head().tolist()
                logger.warning(f"Failed to extract week number from {len(failed_extractions)} rows")
                logger.warning(f"Sample failed values: {original_failed_values}")
        
        return df
    
    def _add_season_field(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Add hardcoded season field to all records.
        
        Args:
            df: DataFrame to add season field to
            
        Returns:
            DataFrame with season field added
        """
        df['season'] = self.season
        logger.info(f"Added season field with value: {self.season}")
        return df
    
    def _generate_gamesummaryid(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Generate gamesummaryid field with format: gs-(season)(week)(awayteamid)(hometeamid)
        Example: gs-202401DALHOU
        
        Args:
            df: DataFrame with season, week, awayteamid, and hometeamid fields
            
        Returns:
            DataFrame with gamesummaryid field added
        """
        required_fields = ['season', 'week', 'awayteamid', 'hometeamid']
        missing_fields = [field for field in required_fields if field not in df.columns]
        
        if missing_fields:
            logger.error(f"Cannot generate gamesummaryid - missing fields: {missing_fields}")
            raise ValueError(f"Missing required fields for gamesummaryid: {missing_fields}")
        
        # Ensure week is 2-digit format and convert to string
        # Handle potential null values and mixed data types
        try:
            # Convert to numeric first, then to string
            df['week_numeric'] = pd.to_numeric(df['week'], errors='coerce')
            df['week_formatted'] = df['week_numeric'].fillna(0).astype(int).astype(str).str.zfill(2)
            df = df.drop('week_numeric', axis=1)  # Clean up temporary column
        except Exception as e:
            logger.error(f"Error formatting week values: {str(e)}")
            # Fallback: treat as strings and pad
            df['week_formatted'] = df['week'].astype(str).str.zfill(2)
        
        # Generate gamesummaryid: gs-(season)(week)(awayteamid)(hometeamid)
        df['gamesummaryid'] = (
            'gs-' + 
            df['season'].astype(str) + 
            df['week_formatted'] + 
            df['awayteamid'].astype(str) + 
            df['hometeamid'].astype(str)
        )
        
        # Remove the temporary week_formatted column
        df = df.drop('week_formatted', axis=1)
        
        logger.info(f"Generated gamesummaryid field for {len(df)} records")
        logger.info(f"Sample gamesummaryid values: {df['gamesummaryid'].head(3).tolist()}")
        
        return df
    
    def _filter_conflicts(self, df: pd.DataFrame, table_name: str, constraint_columns: list) -> pd.DataFrame:
        """
        Filter out records that would conflict with existing database records.
        
        Args:
            df: DataFrame to check for conflicts
            table_name: Target table name
            constraint_columns: Columns to check for conflicts
            
        Returns:
            DataFrame with conflicting records removed
        """
        try:
            # Parse schema and table name
            if '.' in table_name:
                schema, table = table_name.split('.', 1)
                full_table_name = f"{schema}.{table}"
            else:
                schema, table = None, table_name
                full_table_name = table_name
            
            # Check if table exists
            inspector = sa.inspect(self.engine)
            if schema:
                table_exists = inspector.has_table(table, schema=schema)
            else:
                table_exists = inspector.has_table(table)
            
            if not table_exists:
                logger.info(f"Table {full_table_name} does not exist - no conflicts to check")
                return df
            
            # Check which constraint columns exist in the dataframe
            available_columns = [col for col in constraint_columns if col in df.columns]
            if not available_columns:
                logger.warning(f"None of the constraint columns {constraint_columns} found in dataframe")
                return df
            
            logger.info(f"Checking for conflicts on columns: {available_columns}")
            
            # Build WHERE clause for existing records check
            conditions = []
            params = {}
            
            for i, (_, row) in enumerate(df.iterrows()):
                row_conditions = []
                for col in available_columns:
                    if pd.notna(row[col]):
                        param_name = f"{col}_{i}"
                        row_conditions.append(f"{col} = :{param_name}")
                        params[param_name] = row[col]
                
                if row_conditions:
                    conditions.append("(" + " AND ".join(row_conditions) + ")")
            
            if not conditions:
                logger.info("No valid conditions to check - returning all records")
                return df
            
            # Query existing records
            where_clause = " OR ".join(conditions)
            query = f"""
                SELECT {', '.join(available_columns)}
                FROM {full_table_name}
                WHERE {where_clause}
            """
            
            existing_records = pd.read_sql(query, self.engine, params=params)
            
            if len(existing_records) == 0:
                logger.info("No existing conflicts found")
                return df
            
            # Create a set of existing combinations for fast lookup
            existing_combinations = set()
            for _, row in existing_records.iterrows():
                combo = tuple(row[col] for col in available_columns)
                existing_combinations.add(combo)
            
            # Filter out conflicting rows
            def is_not_conflict(row):
                combo = tuple(row[col] for col in available_columns)
                return combo not in existing_combinations
            
            df_filtered = df[df.apply(is_not_conflict, axis=1)].copy()
            
            conflicts_found = len(df) - len(df_filtered)
            if conflicts_found > 0:
                logger.info(f"Found {conflicts_found} conflicting records that will be skipped")
            
            return df_filtered
            
        except Exception as e:
            logger.error(f"Error checking for conflicts: {str(e)}")
            logger.info("Proceeding without conflict checking")
            return df
    
    def load_to_database(self, df: pd.DataFrame, table_name: str = 'stats.playerpropline', 
                        if_exists: str = 'append', chunk_size: int = 1000, 
                        constraint_columns: list = None) -> None:
        """
        Load DataFrame to database table with constraint checking.
        
        Args:
            df: DataFrame to load
            table_name: Target table name (schema.table format)
            if_exists: What to do if table exists ('append', 'replace', 'fail')
            chunk_size: Number of rows to insert at once
            constraint_columns: List of columns to check for conflicts (default: ['gamesummary', 'player', 'betting_event'])
        """
        if constraint_columns is None:
            constraint_columns = ['gamesummaryid', 'player', 'betting_event']
            
        try:
            # Parse schema and table name
            if '.' in table_name:
                schema, table = table_name.split('.', 1)
            else:
                schema, table = None, table_name
            
            logger.info(f"Loading {len(df)} rows to {table_name}")
            
            # Check for existing records and filter out conflicts
            df_filtered = self._filter_conflicts(df, table_name, constraint_columns)
            
            if len(df_filtered) == 0:
                logger.info("No new records to insert after conflict checking")
                return
            
            # Load data in chunks for better performance
            df_filtered.to_sql(
                name=table,
                con=self.engine,
                schema=schema,
                if_exists=if_exists,
                index=False,
                chunksize=chunk_size,
                method='multi'  # Use multi-row insert for better performance
            )
            
            skipped_count = len(df) - len(df_filtered)
            logger.info(f"Successfully loaded {len(df_filtered)} rows to {table_name}")
            if skipped_count > 0:
                logger.info(f"Skipped {skipped_count} rows due to constraint conflicts")
            
        except Exception as e:
            logger.error(f"Error loading to database: {str(e)}")
            raise
    
    def execute_full_load(self, csv_file_path: str, if_exists: str = 'append') -> None:
        """
        Execute the complete CSV to database load process.
        
        Args:
            csv_file_path: Path to the CSV file
            if_exists: What to do if table exists ('append', 'replace', 'fail')
        """
        try:
            # Load and transform CSV
            df_original = self.load_and_transform_csv(csv_file_path)
            
            # Store original data for summary
            original_data = df_original.copy()
            
            # Load to database and get filtered data
            df_filtered = self._get_filtered_data_for_summary(df_original)
            
            # Generate and print summary
            self._print_load_summary(original_data, df_filtered)
            
            logger.info("CSV to database load completed successfully!")
            
        except Exception as e:
            logger.error(f"Load process failed: {str(e)}")
            raise
    
    def _get_filtered_data_for_summary(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Get filtered data after conflict checking for summary purposes.
        """
        constraint_columns = ['gamesummaryid', 'player', 'betting_event']
        df_filtered = self._filter_conflicts(df, 'stats.playerpropline', constraint_columns)
        
        # Actually load the FILTERED data
        if len(df_filtered) > 0:
            self.load_to_database(df_filtered, if_exists='append')
        
        return df_filtered
    
    def _print_load_summary(self, original_data: pd.DataFrame, filtered_data: pd.DataFrame) -> None:
        """
        Print comprehensive load summary grouped by week.
        
        Args:
            original_data: Original DataFrame before filtering
            filtered_data: DataFrame after conflict filtering
        """
        print("\n" + "="*80)
        print(f"LOAD SUMMARY - SEASON {self.season}")
        print("="*80)
        
        # Overall summary
        total_original = len(original_data)
        total_loaded = len(filtered_data)
        total_skipped = total_original - total_loaded
        
        print(f"OVERALL TOTALS:")
        print(f"  Total Records Processed: {total_original:,}")
        print(f"  Records Loaded:         {total_loaded:,}")
        print(f"  Records Skipped:        {total_skipped:,}")
        print(f"  Load Success Rate:      {(total_loaded/total_original*100):.1f}%")
        print()
        
        # Create skipped data for analysis
        if total_skipped > 0:
            # Use set difference on a unique identifier to find skipped records
            if 'gamesummaryid' in original_data.columns and 'player' in original_data.columns and 'betting_event' in original_data.columns:
                # Create unique identifiers
                original_ids = set(original_data['gamesummaryid'] + '|' + original_data['player'] + '|' + original_data['betting_event'])
                loaded_ids = set(filtered_data['gamesummaryid'] + '|' + filtered_data['player'] + '|' + filtered_data['betting_event']) if len(filtered_data) > 0 else set()
                skipped_ids = original_ids - loaded_ids
                
                # Filter skipped records
                if skipped_ids:
                    original_combined = original_data['gamesummaryid'] + '|' + original_data['player'] + '|' + original_data['betting_event']
                    skipped_data = original_data[original_combined.isin(skipped_ids)]
                else:
                    skipped_data = pd.DataFrame()
            else:
                skipped_data = pd.DataFrame()
        else:
            skipped_data = pd.DataFrame()
        
        # Weekly summary
        print("WEEKLY BREAKDOWN:")
        print("-" * 80)
        print(f"{'Week':<6} {'Games':<8} {'Loaded':<8} {'Skipped':<8} {'Success%':<9} {'Betting Events':<15}")
        print("-" * 80)
        
        # Get unique weeks and sort them
        all_weeks = sorted(original_data['week'].unique())
        
        total_games_original = 0
        total_games_loaded = 0
        
        for week in all_weeks:
            # Original data for this week
            week_original = original_data[original_data['week'] == week]
            week_loaded = filtered_data[filtered_data['week'] == week] if len(filtered_data) > 0 else pd.DataFrame()
            week_skipped = len(week_original) - len(week_loaded)
            
            # Count unique games (gamesummaryid)
            games_original = week_original['gamesummaryid'].nunique() if 'gamesummaryid' in week_original.columns else 0
            games_loaded = week_loaded['gamesummaryid'].nunique() if len(week_loaded) > 0 and 'gamesummaryid' in week_loaded.columns else 0
            
            total_games_original += games_original
            total_games_loaded += games_loaded
            
            # Success rate
            success_rate = (len(week_loaded) / len(week_original) * 100) if len(week_original) > 0 else 0
            
            # Betting events count
            betting_events = week_original['betting_event'].nunique() if 'betting_event' in week_original.columns else 0
            
            # Convert week number to display format
            week_display = self._format_week_display(week)
            
            print(f"{week_display:<6} {games_original:<8} {len(week_loaded):<8} {week_skipped:<8} {success_rate:<8.1f}% {betting_events:<15}")
        
        print("-" * 80)
        print(f"{'TOTAL':<6} {total_games_original:<8} {total_loaded:<8} {total_skipped:<8} {(total_loaded/total_original*100):<8.1f}%")
        print()
        
        # Betting events summary
        self._print_betting_events_summary(original_data, filtered_data)
        
        # Conflict analysis if there were skips
        if total_skipped > 0:
            self._print_conflict_analysis(skipped_data)
        
        print("="*80)
    
    def _format_week_display(self, week: int) -> str:
        """Format week number for display."""
        try:
            week_num = int(week)
            if week_num == 19:
                return "WC"
            elif week_num == 20:
                return "DIV"
            elif week_num == 21:
                return "CONF"
            elif week_num == 22:
                return "SB"
            else:
                return str(week_num)
        except:
            return str(week)
    
    def _print_betting_events_summary(self, original_data: pd.DataFrame, filtered_data: pd.DataFrame) -> None:
        """Print summary by betting event type."""
        print("BETTING EVENTS BREAKDOWN:")
        print("-" * 60)
        print(f"{'Betting Event':<25} {'Original':<10} {'Loaded':<10} {'Skipped':<10}")
        print("-" * 60)
        
        if 'betting_event' in original_data.columns:
            betting_events = sorted(original_data['betting_event'].unique())
            
            for event in betting_events:
                event_original = len(original_data[original_data['betting_event'] == event])
                event_loaded = len(filtered_data[filtered_data['betting_event'] == event]) if len(filtered_data) > 0 else 0
                event_skipped = event_original - event_loaded
                
                # Truncate long event names
                event_display = event[:24] if len(event) > 24 else event
                
                print(f"{event_display:<25} {event_original:<10} {event_loaded:<10} {event_skipped:<10}")
        
        print()
    
    def _print_conflict_analysis(self, skipped_data: pd.DataFrame) -> None:
        """Print analysis of skipped records."""
        print("CONFLICT ANALYSIS:")
        print("-" * 40)
        
        if len(skipped_data) > 0:
            # Top players with conflicts
            if 'player' in skipped_data.columns:
                top_players = skipped_data['player'].value_counts().head(5)
                print("Top 5 Players with Conflicts:")
                for player, count in top_players.items():
                    print(f"  {player}: {count} records")
                print()
            
            # Top betting events with conflicts
            if 'betting_event' in skipped_data.columns:
                top_events = skipped_data['betting_event'].value_counts().head(5)
                print("Top 5 Betting Events with Conflicts:")
                for event, count in top_events.items():
                    event_display = event[:30] + "..." if len(event) > 30 else event
                    print(f"  {event_display}: {count} records")
                print()
        
        print()

def main():
    """
    Example usage of the CSV to DB loader.
    """
    # Database connection string - UPDATE THIS WITH YOUR ACTUAL CONNECTION
    CONNECTION_STRING = DATABASE_URL
    
    # CSV file path - UPDATE THIS WITH YOUR ACTUAL FILE PATH
    CSV_FILE_PATH = "C:\\NFL Predictive Model\\ETL\\NFL_Model_ETL\\nfl_props_2025_weeks_1_6.csv"

    
    try:
        # Initialize loader
        loader = CSVToDBLoader(CONNECTION_STRING, season="2025")  # Change season value here
        
        # Execute the load
        loader.execute_full_load(
            csv_file_path=CSV_FILE_PATH,
            if_exists='append'  # Change to 'replace' to overwrite existing data
        )
        
    except Exception as e:
        logger.error(f"Script execution failed: {str(e)}")
        return 
    
    return 0

if __name__ == "__main__":
    exit(main())