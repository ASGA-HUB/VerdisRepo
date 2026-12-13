import logging
import os
import struct
import requests
import pyodbc
import azure.functions as func
from azure.identity import DefaultAzureCredential

app = func.FunctionApp()

def get_sql_connection():
    server = os.environ["SQL_SERVER"]       # e.g., myserver.database.windows.net
    database = os.environ["SQL_DATABASE"]   # e.g., mydb
    driver = "{ODBC Driver 18 for SQL Server}"
    
    # Authenticate securely using Azure Managed Identity
    credential = DefaultAzureCredential()
    token_bytes = credential.get_token("https://windows.net").token.encode("UTF-16-LE")
    token_struct = struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)
    SQL_COPT_SS_ACCESS_TOKEN = 1256
    
    conn_str = f"DRIVER={driver};SERVER={server};DATABASE={database};Encrypt=yes;TrustServerCertificate=no;"
    return pyodbc.connect(conn_str, attrs_before={SQL_COPT_SS_ACCESS_TOKEN: token_struct})

def fetch_api_data():
    
    api_url = os.environ["https://www.ecfr.gov/api/admin/v1/agencies.json"]
    ### url = "https://www.ecfr.gov/api/admin/v1/agencies.json"
    ###api_key = os.environ["EXTERNAL_API_KEY"]
    headers = {"Authorization": f"Bearer {api_key}", "Accept": "application/json"}
    
    all_records = []
    while api_url:
        response = requests.get(api_url, headers=headers, timeout=30)
        response.raise_for_status()
        payload = response.json()
        
        # Adjust keys based on the external API's JSON structure
        all_records.extend(payload.get("data", []))
        api_url = payload.get("next_page_url")  # Loops until pagination ends
        
    return all_records

# Runs every hour at minute 0 (CRON format: second minute hour day month day-of-week)
@app.timer_trigger(schedule="0 0 * * * *", arg_name="myTimer", run_on_startup=False)
def sync_external_api(myTimer: func.TimerRequest) -> None:
    logging.info("Starting API data sync...")
    
    records = fetch_api_data()
    if not records:
        logging.info("No new records found.")
        return

    conn = get_sql_connection()
    cursor = conn.cursor()
    
    # Enable fast_executemany for high-speed bulk operations
    cursor.fast_executemany = True

    # Upsert query: updates existing rows by ID, inserts new ones
    merge_sql = """
    MERGE INTO TargetTable AS target
    USING (VALUES (?, ?, ?)) AS source (ExternalId, Name, UpdatedAt)
    ON target.ExternalId = source.ExternalId
    WHEN MATCHED THEN
        UPDATE SET target.Name = source.Name, target.UpdatedAt = source.UpdatedAt
    WHEN NOT MATCHED THEN
        INSERT (ExternalId, Name, UpdatedAt)
        VALUES (source.ExternalId, source.Name, source.UpdatedAt);
    """
    
    rows = [(item["id"], item["name"], item["updated_at"]) for item in records]
    
    try:
        cursor.executemany(merge_sql, rows)
        conn.commit()
        logging.info(f"Successfully synced {len(rows)} records.")
    except Exception as e:
        conn.rollback()
        logging.error(f"Database sync failed: {e}")
        raise
    finally:
        cursor.close()
        conn.close()
