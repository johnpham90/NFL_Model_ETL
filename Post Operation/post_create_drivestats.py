
# Update drivestats with time_end. This includes logic for drives that span across multiple quarters. also takes into account OT for regular and playoff games
""""
WITH time_calculations AS (
    SELECT 
        drivestatsid,
        gamesummaryid,
        teamid,
        is_home,
        drive_num,
        quarter,
        time_start,
        time_total,
        season,
        week,
        
        -- Convert time_start to seconds
        (CAST(SPLIT_PART(time_start, ':', 1) AS INT) * 60 + CAST(SPLIT_PART(time_start, ':', 2) AS INT)) AS time_start_seconds,
        
        -- Convert time_total to seconds
        (CAST(SPLIT_PART(time_total, ':', 1) AS INT) * 60 + CAST(SPLIT_PART(time_total, ':', 2) AS INT)) AS time_total_seconds,
        
        -- Determine the maximum time per quarter based on season, week, and quarter
        CASE 
            WHEN season >= 2017 AND quarter = 5 AND week > 18 THEN 900  -- Playoff overtime (15 minutes, 2017 onward)
            WHEN season >= 2017 AND quarter = 5 THEN 600               -- Regular season overtime (10 minutes, 2017 onward)
            WHEN season <= 2016 AND quarter = 5 THEN 900              -- Regular and playoff overtime (15 minutes, 2016 and earlier)
            WHEN season >= 2021 AND week > 18 THEN 900                -- Playoffs (week > 18, 2021 onward)
            WHEN season <= 2020 AND week > 17 THEN 900                -- Playoffs (week > 17, 2020 and earlier)
            ELSE 900                                                  -- Regular quarters (15 minutes)
        END AS max_time_seconds
    FROM stats.drivestats
),
calculated_time_end AS (
    SELECT 
        tc.drivestatsid,
        tc.gamesummaryid,
        tc.teamid,
        tc.is_home,
        tc.drive_num,
        tc.quarter,
        tc.time_start,
        tc.time_total,
        tc.season,
        tc.week,
        
        -- Calculate the remaining time in seconds with overflow logic
        CASE 
            WHEN tc.time_total_seconds <= tc.time_start_seconds THEN  -- Normal case
                tc.time_start_seconds - tc.time_total_seconds
            ELSE
                tc.max_time_seconds - (tc.time_total_seconds - tc.time_start_seconds)  -- Handle overflow
        END AS time_end_seconds,
        
        -- Convert time_end_seconds back to MM:SS format
        CASE 
            WHEN tc.time_total_seconds <= tc.time_start_seconds THEN  -- Normal case
                FLOOR((tc.time_start_seconds - tc.time_total_seconds) / 60) || ':' ||
                LPAD(((tc.time_start_seconds - tc.time_total_seconds) % 60)::TEXT, 2, '0')
            ELSE
                FLOOR((tc.max_time_seconds - (tc.time_total_seconds - tc.time_start_seconds)) / 60) || ':' ||
                LPAD(((tc.max_time_seconds - (tc.time_total_seconds - tc.time_start_seconds)) % 60)::TEXT, 2, '0')
        END AS time_end
    FROM time_calculations tc
)
UPDATE stats.drivestats ds
SET time_end = cte.time_end
FROM calculated_time_end cte
WHERE ds.drivestatsid = cte.drivestatsid
"""