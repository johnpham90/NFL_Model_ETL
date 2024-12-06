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
    "password": "Football1!"
}
