import requests
import pandas as pd
import psycopg2
from difflib import SequenceMatcher
import re
import unicodedata
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from Utilities.current_week_api import get_nfl_current_week


class NFLInjuryStatusUpdater:
    def __init__(self):
        self.DB_PARAMS = {
            "host": "db.dznwitnvhigmzjagvavn.supabase.co",
            "database": "postgres",
            "user": "postgres",
            "password": "Football1!",
            "port": 5432
        }
        self.API_KEY = "69c2e9d1866745c6a493fb2c255c51bf"

        # mapping Team from API -> your roster codes
        self.teamid_mapping = {
            'ARI': 'ARI','ATL': 'ATL','BAL': 'BAL','BUF': 'BUF','CAR': 'CAR','CHI': 'CHI',
            'CIN': 'CIN','CLE': 'CLE','DAL': 'DAL','DEN': 'DEN','DET': 'DET','GB': 'GNB',
            'HOU': 'HOU','JAX': 'JAX','KC': 'KAN','MIA': 'MIA','MIN': 'MIN','NE': 'NWE',
            'NO': 'NOR','NYG': 'NYG','NYJ': 'NYJ','LV': 'LVR','PHI': 'PHI','PIT': 'PIT',
            'LAC': 'LAC','IND': 'IND','SFO': 'SF','LAR': 'LAR','TB': 'TAM','TEN': 'TEN',
            'WAS': 'WAS'
        }

    def connect_to_database(self):
        try:
            return psycopg2.connect(**self.DB_PARAMS)
        except Exception as e:
            print(f"✗ Error connecting to DB: {e}")
            return None

    def fetch_injury_data_from_api(self, season: int, season_type: str, week: int) -> pd.DataFrame:
        url = f"https://api.sportsdata.io/v3/nfl/stats/json/Injuries/{season}{season_type}/{week}?key={self.API_KEY}"
        try:
            resp = requests.get(url, timeout=30)
            resp.raise_for_status()
            data = resp.json() or []
            rows = []
            for entry in data:
                api_team = (entry.get("Team") or "").strip()
                rows.append({
                    "player_name": entry.get("Name", ""),
                    "teamid": self.teamid_mapping.get(api_team, "UNKNOWN"),
                    "declared_inactive": entry.get("DeclaredInactive", False)
                })
            return pd.DataFrame(rows)
        except Exception as e:
            print(f"✗ Error fetching injury data: {e}")
            return pd.DataFrame()

    def get_current_roster(self) -> pd.DataFrame:
        conn = self.connect_to_database()
        if not conn:
            return pd.DataFrame()
        try:
            query = """
            SELECT playerid, playername, teamid, injury_status
            FROM stats.currentseasonroster
            """
            df = pd.read_sql_query(query, conn)
            conn.close()
            return df
        except Exception as e:
            print(f"✗ Error retrieving roster: {e}")
            if conn: conn.close()
            return pd.DataFrame()

    # --- simple name matching ---
    _SUFFIX_RE = re.compile(r"\b(jr\.?|sr\.?|ii|iii|iv)\b", re.I)
    def _normalize(self, s: str) -> str:
        s = unicodedata.normalize("NFKD", s)
        s = s.encode("ascii", "ignore").decode("ascii")
        s = self._SUFFIX_RE.sub("", s)
        return re.sub(r"\s+", " ", s).strip().lower()

    def similarity_score(self, a: str, b: str) -> float:
        return SequenceMatcher(None, self._normalize(a), self._normalize(b)).ratio()

    def match_injured_players(self, injuries: pd.DataFrame, roster: pd.DataFrame):
        matches = []
        inactive = injuries[injuries["declared_inactive"] == True]
        for _, row in inactive.iterrows():
            team_roster = roster[roster["teamid"] == row["teamid"]]
            best, score = None, 0
            for _, r in team_roster.iterrows():
                s = self.similarity_score(row["player_name"], r["playername"])
                if s > score and s >= 0.85:
                    score, best = s, r
            if best is not None:
                matches.append({
                    "playerid": best["playerid"],
                    "our_name": best["playername"],
                    "teamid": row["teamid"]
                })
        return matches

    def update_injury_status(self, season=2025, season_type="REG", week=1):
        injuries = self.fetch_injury_data_from_api(season, season_type, week)
        roster = self.get_current_roster()
        if injuries.empty or roster.empty:
            print("✗ Missing data.")
            return False

        # --- Debug info ---
        if "declared_inactive" in injuries.columns:
            print("API DeclaredInactive count:", injuries["declared_inactive"].sum())
        else:
            print("⚠️ No declared_inactive column in API response")

        matches = self.match_injured_players(injuries, roster)

        # --- Debug info ---
        print("Matched inactive players:", len(matches))
        if matches:
            print("Sample matches (first 5):", [m["our_name"] for m in matches[:5]])

        if not matches:
            print(f"No inactive players to update for {season} {season_type} Week {week}.")
            return True

        conn = self.connect_to_database()
        if not conn: return False
        try:
            cur = conn.cursor()
            for m in matches:
                cur.execute("""
                    UPDATE stats.currentseasonroster
                    SET injury_status = %s
                    WHERE playerid = %s
                """, ("INACTIVE", m["playerid"]))
            conn.commit()
            cur.close()
            conn.close()
            print(f"✅ Set {len(matches)} players to INACTIVE for {season} {season_type} Week {week}.")
            return True
        except Exception as e:
            print(f"✗ Error updating DB: {e}")
            conn.rollback()
            conn.close()
            return False

# -------------------------
# Run directly with params
# -------------------------
if __name__ == "__main__":
    updater = NFLInjuryStatusUpdater()

    current_week = get_nfl_current_week()

    # Set parameters here
    SEASON = 2025
    SEASON_TYPE = "REG"   # REG, PRE, or POST
    WEEK = current_week

    updater.update_injury_status(season=SEASON, season_type=SEASON_TYPE, week=WEEK)
