"""
NFLverse Data Explorer
======================

Explore available data from nflverse via nflreadpy:
- Play-by-play with EPA, WPA, CPOE
- Player stats (weekly aggregates)
- Next Gen Stats (passing, rushing, receiving)
- Snap counts and more

Note: nflreadpy returns Polars DataFrames by default.
Convert to pandas with: df.to_pandas()
"""

import nflreadpy as nfl
import polars as pl
from datetime import datetime

def print_section(title: str):
    """Print a formatted section header"""
    print(f"\n{'='*70}")
    print(f"  {title}")
    print(f"{'='*70}")

def explore_pbp():
    """Explore play-by-play data with EPA/WPA columns"""
    print_section("PLAY-BY-PLAY DATA (2024)")
    
    try:
        pbp = nfl.load_pbp([2024])
        print(f"Shape: {pbp.shape[0]:,} rows x {pbp.shape[1]} columns")
        print(f"Columns: {pbp.shape[1]}")
        
        # Group columns by category
        all_cols = pbp.columns
        
        # Key advanced stats columns
        epa_cols = [c for c in all_cols if 'epa' in c.lower()]
        wpa_cols = [c for c in all_cols if 'wpa' in c.lower() or 'wp' in c.lower()]
        cpoe_cols = [c for c in all_cols if 'cpoe' in c.lower() or 'cp' in c.lower()]
        air_cols = [c for c in all_cols if 'air' in c.lower()]
        yac_cols = [c for c in all_cols if 'yac' in c.lower()]
        success_cols = [c for c in all_cols if 'success' in c.lower()]
        xpass_cols = [c for c in all_cols if 'xpass' in c.lower() or 'pass_oe' in c.lower()]
        
        print(f"\n--- ADVANCED STATS COLUMNS ---")
        print(f"EPA columns ({len(epa_cols)}): {epa_cols[:10]}")
        print(f"WPA/WP columns ({len(wpa_cols)}): {wpa_cols[:10]}")
        print(f"CPOE columns ({len(cpoe_cols)}): {cpoe_cols}")
        print(f"Air yards columns ({len(air_cols)}): {air_cols[:10]}")
        print(f"YAC columns ({len(yac_cols)}): {yac_cols}")
        print(f"Success columns ({len(success_cols)}): {success_cols}")
        print(f"xPass columns ({len(xpass_cols)}): {xpass_cols}")
        
        # Sample data for QB passes
        print(f"\n--- SAMPLE QB PASSING PLAYS ---")
        pass_plays = pbp.filter(
            (pl.col("play_type") == "pass") & 
            pl.col("passer_player_name").is_not_null()
        ).select([
            "passer_player_name", "posteam", "week",
            "epa", "qb_epa", "air_epa", "yac_epa",
            "cpoe", "air_yards", "yards_after_catch",
            "wp", "wpa", "success"
        ]).head(5)
        
        print(pass_plays)
        
        # QB season totals
        print(f"\n--- TOP 10 QBs BY TOTAL EPA (2024) ---")
        qb_epa = pbp.filter(
            (pl.col("play_type") == "pass") & 
            pl.col("passer_player_name").is_not_null()
        ).group_by("passer_player_name").agg([
            pl.col("epa").sum().alias("total_epa"),
            pl.col("epa").mean().alias("epa_per_play"),
            pl.col("cpoe").mean().alias("avg_cpoe"),
            pl.len().alias("attempts")
        ]).filter(
            pl.col("attempts") >= 100
        ).sort("total_epa", descending=True).head(10)
        
        print(qb_epa)
        
        return pbp
        
    except Exception as e:
        print(f"Error loading PBP data: {e}")
        import traceback
        traceback.print_exc()
        return None

def explore_player_stats():
    """Explore weekly player stats"""
    print_section("WEEKLY PLAYER STATS (2024)")
    
    try:
        stats = nfl.load_player_stats([2024])
        print(f"Shape: {stats.shape[0]:,} rows x {stats.shape[1]} columns")
        
        all_cols = stats.columns
        print(f"\nAll columns:\n{all_cols}")
        
        # Sample passing stats
        print(f"\n--- SAMPLE PASSING STATS ---")
        passing = stats.filter(
            pl.col("attempts").is_not_null() &
            (pl.col("attempts") > 0)
        ).select([
            "player_display_name", "team", "week",
            "completions", "attempts", "passing_yards",
            "passing_tds", "passing_interceptions",
            "passing_epa", "passing_cpoe", "pacr"
        ]).head(10)
        
        print(passing)
        
        # Season totals by player
        print(f"\n--- TOP 10 QBs BY PASSING EPA (2024 Season) ---")
        qb_totals = stats.filter(
            pl.col("attempts").is_not_null() &
            (pl.col("attempts") > 0)
        ).group_by("player_display_name").agg([
            pl.col("passing_epa").sum().alias("total_passing_epa"),
            pl.col("attempts").sum().alias("total_attempts"),
            pl.col("passing_yards").sum().alias("total_yards"),
            pl.col("passing_tds").sum().alias("total_tds"),
        ]).filter(
            pl.col("total_attempts") >= 100
        ).sort("total_passing_epa", descending=True).head(10)
        
        print(qb_totals)
        
        return stats
        
    except Exception as e:
        print(f"Error loading player stats: {e}")
        import traceback
        traceback.print_exc()
        return None

def explore_ngs():
    """Explore Next Gen Stats data"""
    print_section("NEXT GEN STATS (2024)")
    
    for stat_type in ["passing", "receiving", "rushing"]:
        print(f"\n--- NGS {stat_type.upper()} ---")
        try:
            ngs_data = nfl.load_nextgen_stats(seasons=[2024], stat_type=stat_type)
            print(f"Shape: {ngs_data.shape[0]:,} rows x {ngs_data.shape[1]} columns")
            print(f"Columns: {ngs_data.columns}")
            print(f"\nSample Data:")
            print(ngs_data.head(5))
        except Exception as e:
            print(f"Error loading NGS {stat_type}: {e}")

def explore_snap_counts():
    """Explore snap count data"""
    print_section("SNAP COUNTS (2024)")
    
    try:
        snaps = nfl.load_snap_counts([2024])
        print(f"Shape: {snaps.shape[0]:,} rows x {snaps.shape[1]} columns")
        print(f"Columns: {snaps.columns}")
        
        print(f"\nSample Snap Count Data:")
        print(snaps.head(10))
        
        return snaps
    except Exception as e:
        print(f"Error loading snap counts: {e}")
        import traceback
        traceback.print_exc()
        return None

def explore_rosters():
    """Explore roster data"""
    print_section("ROSTER DATA (2024)")
    
    try:
        rosters = nfl.load_rosters([2024])
        print(f"Shape: {rosters.shape[0]:,} rows x {rosters.shape[1]} columns")
        print(f"Columns: {rosters.columns}")
        
        # Show ID columns for mapping
        id_cols = [c for c in rosters.columns if 'id' in c.lower()]
        print(f"\nID columns for cross-referencing: {id_cols}")
        
        print(f"\nSample Roster Data:")
        print(rosters.select([
            "full_name", "gsis_id", "espn_id", "pfr_id",
            "position", "team", "jersey_number"
        ]).head(10))
        
        return rosters
    except Exception as e:
        print(f"Error loading rosters: {e}")
        import traceback
        traceback.print_exc()
        return None

def explore_schedules():
    """Explore schedule data"""
    print_section("SCHEDULE DATA (2024)")
    
    try:
        schedules = nfl.load_schedules([2024])
        print(f"Shape: {schedules.shape[0]:,} rows x {schedules.shape[1]} columns")
        print(f"Columns: {schedules.columns}")
        
        print(f"\nSample Schedule Data:")
        key_cols = [c for c in ["game_id", "week", "home_team", "away_team", 
                                "home_score", "away_score", "spread_line", 
                                "total_line", "result", "total"] 
                   if c in schedules.columns]
        print(schedules.select(key_cols).head(10))
        
        return schedules
    except Exception as e:
        print(f"Error loading schedules: {e}")
        import traceback
        traceback.print_exc()
        return None

def list_all_available_functions():
    """List all available nflreadpy functions"""
    print_section("AVAILABLE NFLREADPY FUNCTIONS")
    
    funcs = [attr for attr in dir(nfl) if attr.startswith('load_') or attr.startswith('import_')]
    print(f"Available data loading functions:")
    for func in sorted(funcs):
        print(f"  - nfl.{func}()")

def main():
    """Main exploration runner"""
    print("\n" + "="*70)
    print("  NFLVERSE DATA EXPLORATION")
    print(f"  Using nflreadpy - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("="*70)
    
    # List available functions
    list_all_available_functions()
    
    # Explore each data source
    explore_pbp()
    explore_player_stats()
    explore_ngs()
    explore_snap_counts()
    explore_rosters()
    explore_schedules()
    
    print_section("EXPLORATION COMPLETE")
    print("""
Key Takeaways:
- Play-by-play has 370+ columns including EPA, WPA, CPOE pre-calculated
- Player stats have weekly aggregates with passing_epa, rushing_epa, etc.
- NGS data available from 2016+ with tracking metrics
- Roster data includes multiple ID systems (gsis_id, espn_id, etc.)
- Data returns as Polars DataFrames - use .to_pandas() to convert

Next Steps:
1. Compare nflverse player IDs with your database
2. Decide which metrics to integrate (EPA, CPOE, NGS tracking)
3. Create database tables for new data
4. Build ETL pipeline similar to your existing loaders
""")

if __name__ == "__main__":
    main()
