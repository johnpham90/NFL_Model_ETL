# **NFL Stats ETL Pipeline Script**

## **Overview**
This script processes NFL stats data by:
1. Loading data from Excel files.
2. Transforming the data (e.g., populating team IDs, assigning unique game and drive stats IDs).
3. Loading the transformed data into a PostgreSQL database.

The script uses **Prefect** for flow orchestration, **pandas** for data manipulation, and **psycopg2** for database interactions.
To start server go to Git Bash and Run command 
```
prefect server start
#Navigate to    http://127.0.0.1:4200
````


## **Script Components**

### **1. Database Configuration**
The script defines the PostgreSQL connection parameters:
```python
DB_PARAMS = {
    "host": "localhost",
    "database": "NFL_Betting_Model",
    "user": "postgres",
    "password": "Set via DATABASE_URL in Utilities/db_utilis.py"
}
This configuration is used for all database interactions, including loading data and schema validation.

```

### **2. Prefect Tasks**
#### **a. `load_excel_files`**
- **Input**: Base directory path, year, and week.
- **Output**: A dictionary where keys are filenames (without extensions) and values are pandas DataFrames.
- **Features**:
  - Skips temporary Excel files (files starting with `~$`).
  - Standardizes column names for database compatibility.

#### **b. `populate_team_ids`**
- **Input**: DataFrames dictionary.
- **Output**: Updated DataFrames with `teamid`, `awayteamid`, and `hometeamid` columns.
- **Features**:
  - Maps team names to standard IDs.
  - Handles legacy team names and renames `team` columns where necessary.

#### **c. `assign_gamesummary_ids`**
- **Input**: DataFrames dictionary.
- **Output**: Updated DataFrames with a `gamesummaryid` column.
- **Logic**:
  - Combines `season`, `week`, `awayteamid`, and `hometeamid` to generate unique game IDs.
  - Ensures weeks are zero-padded for uniformity.

#### **d. `assign_drivestats_ids`**
- **Input**: DataFrames dictionary.
- **Output**: Updated DataFrames with a `drivestatsid` column.
- **Logic**:
  - Combines `season`, `week`, `awayteamid`, `hometeamid`, and `quarter` to create unique drive IDs.

---

### **3. PostgreSQL Interactions**
#### **a. `add_missing_columns`**
- Checks the target table schema for missing columns.
- Dynamically adds missing columns to the database with appropriate data types.

#### **b. `dynamic_type_conversion`**
- Matches DataFrame column types to the PostgreSQL schema.
- Converts column types (e.g., `int`, `float`, `bool`) to align with the database.

#### **c. `load_table`**
- Uses a temporary table for efficient data loading:
  1. Creates a temporary table that matches the target table's structure.
  2. Loads the data into the temporary table.
  3. Inserts the data from the temporary table into the main table.

---

### **4. Prefect Flows**
#### **a. `transform_stats`**
- Combines multiple transformation tasks into a single flow:
  - Loads Excel files.
  - Populates team IDs.
  - Assigns game summary and drive stats IDs.
- Returns transformed DataFrames ready for loading.

#### **b. `load_stats_to_postgres`**
- Handles the loading of transformed DataFrames into PostgreSQL:
  - Validates the presence of required tables and columns.
  - Loads data in a strict order to maintain data integrity.

#### **c. `process_multiple_periods`**
- Orchestrates the entire ETL process for multiple years and weeks.
- Iterates over the specified years and weeks:
  1. Runs `transform_stats`.
  2. Loads the transformed data into PostgreSQL with `load_stats_to_postgres`.

---

## **Running the Script**
1. **Set the Directory**: Ensure the base directory contains subfolders for each year and week.
2. **Define the Periods**:
   - Update the `years_to_process` and `weeks_to_process` variables to specify the data range.
3. **Execute the Script**:
   - Run the script:
     ```bash
     python main.py
     ```
   - The script will process the specified periods sequentially.

---

## **Sample Directory Structure**
C:\NFLStats\data ├── 2008 │ ├── Week_11 │ │ ├── Defense_Stats.xlsx │ │ ├── Game_Summary_Stats.xlsx │ │ ├── ... │ └── Week_12 │ ├── ... ├── 2009 │ ├── ...


## **Error Handling**
### **1. File Errors**
- Logs missing or invalid files.
- Skips temporary files.

### **2. Database Errors**
- Adds missing columns to database tables dynamically.
- Rolls back the transaction on failure to maintain data integrity.

### **3. Transformation Errors**
- Verifies required columns before generating IDs.
- Logs detailed debug information for troubleshooting.
