from prefect import task, flow
from sqlalchemy import text, MetaData, Table, Column, String, Integer
import pandas as pd
import sys
from typing import List, Dict
from sqlalchemy import create_engine
sys.path.append("c:/NFL Predictive Model/ETL/NFL_Model_ETL/")
from Utilities.db_utilis import get_connection


@task
def pull_games_season(season: int) -> pd.DataFrame:
    engine = get_connection()
    if engine is None:
        raise Exception("Failed to connect to the database.")

    query = text("""
        SELECT week, hometeamid, awayteamid, season
        FROM stats.gamesummary
        WHERE season = :season
          AND week BETWEEN 1 AND 17
    """)
    df = pd.read_sql_query(query, engine, params={"season": season})
    return df


@task
def compute_bye_weeks(games_df: pd.DataFrame, current_week: int = None) -> pd.DataFrame:
    if games_df.empty:
        raise ValueError("Games DataFrame is empty. Cannot compute bye weeks.")

    all_teams = pd.unique(games_df[['hometeamid', 'awayteamid']].values.ravel())
    season = games_df['season'].iloc[0]

    # Use provided current_week, or fallback to the latest week in the data
    if current_week is None:
        current_week = games_df['week'].max()
    print(f"📆 Evaluating bye weeks up to Week {current_week} for season {season}")

    # Track weeks played by each team
    weeks_played: Dict[str, set] = {team: set() for team in all_teams}
    for _, row in games_df.iterrows():
        weeks_played[row['hometeamid']].add(row['week'])
        weeks_played[row['awayteamid']].add(row['week'])

    bye_week_records: List[Dict] = []
    for team, weeks in weeks_played.items():
        expected_weeks = set(range(1, current_week + 1))
        missing_weeks = sorted(expected_weeks - weeks)

        if len(missing_weeks) == 1:
            bye_week_records.append({
                "teamid": team,
                "season": season,
                "bye_week": missing_weeks[0]
            })
        else:
            print(f"ℹ️ Skipping team {team}: missing weeks = {missing_weeks}")

    result_df = pd.DataFrame(bye_week_records)
    print(f"✅ Computed bye weeks for {len(result_df)} teams")
    return result_df


@task
def write_bye_weeks_to_db(bye_df: pd.DataFrame):
    if bye_df.empty:
        print("Bye weeks DataFrame is empty. Nothing to write.")
        return

    engine = get_connection()
    if engine is None:
        raise Exception("Failed to connect to the database.")

    # Make sure types are native Python to avoid DB driver issues
    bye_df = bye_df.astype({"season": int, "bye_week": "Int64"})

    with engine.connect() as conn:
        # Get existing records using a different approach
        team_season_list = [(row["teamid"], row["season"]) for _, row in bye_df.iterrows()]
        
        if not team_season_list:
            print("No data to process.")
            return

        # Option 2: More efficient approach using VALUES clause
        if team_season_list:
            # Create VALUES clause for the query
            values_clause = ", ".join([f"('{teamid}', {season})" for teamid, season in team_season_list])
            
            query = f"""
                SELECT b.id, b.teamid, b.season 
                FROM stats.byeweek b
                INNER JOIN (VALUES {values_clause}) AS v(teamid, season)
                ON b.teamid = v.teamid AND b.season = v.season
            """
            
            result = conn.execute(text(query)).fetchall()
            existing_df = pd.DataFrame([{"id": row[0], "teamid": row[1], "season": row[2]} for row in result])
        else:
            existing_df = pd.DataFrame()

        # Merge existing ids into bye_df
        if not existing_df.empty:
            bye_df = bye_df.merge(existing_df, on=["teamid", "season"], how="left")
        else:
            bye_df["id"] = None

        for _, row in bye_df.iterrows():
            if pd.notna(row.get("id")):
                # UPDATE by id
                conn.execute(
                    text("""
                        UPDATE stats.byeweek
                        SET bye_week = :bye_week
                        WHERE id = :id
                    """),
                    {"bye_week": int(row["bye_week"]), "id": int(row["id"])}
                )
            else:
                # INSERT new row
                conn.execute(
                    text("""
                        INSERT INTO stats.byeweek (teamid, season, bye_week)
                        VALUES (:teamid, :season, :bye_week)
                    """),
                    {"teamid": row["teamid"], "season": int(row["season"]), "bye_week": int(row["bye_week"])}
                )

        conn.commit()

    print(f"✅ Finished upserting {len(bye_df)} rows into stats.byeweek")


@flow(name="Build Bye Weeks")
def build_bye_week_flow(season: int):
    games_df = pull_games_season(season)
    bye_df = compute_bye_weeks(games_df)
    write_bye_weeks_to_db(bye_df)


if __name__ == "__main__":
        season = 2005
        print(f"\n🏈 Processing bye weeks for {season}")
        build_bye_week_flow(season)