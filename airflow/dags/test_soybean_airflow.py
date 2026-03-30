from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from datetime import datetime, timedelta
import requests
import pandas as pd
import io
import time
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# 1. Default arguments
default_args = {
    'owner': 'vishal',
    'depends_on_past': False,
    'start_date': datetime(2026, 3, 29),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def fetch_agmarknet_to_s3():
    # --- YOUR TESTED LOGIC START ---
    API_KEY = "579b464db66ec23bdd0000018d21ff75406245527c16718d0e8340f7"
    URL = "https://api.data.gov.in/resource/35985678-0d79-46b4-9ed6-6f13308a1d24"

    session = requests.Session()
    retry = Retry(
        total=5,
        backoff_factor=2,
        status_forcelist=[500, 502, 503, 504]
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)

    today = datetime.today()
    start_date = today - timedelta(days=15)
    all_records = []
    current_date = start_date

    while current_date <= today:
        date_str = current_date.strftime("%d/%m/%Y")
        print(f"Fetching data for: {date_str}")

        params = {
            "api-key": API_KEY,
            "format": "json",
            "limit": 1000,
            "filters[State]": "Maharashtra",
            "filters[Commodity]": "Soyabean",
            "filters[Arrival_Date]": date_str
        }

        try:
            response = session.get(URL, params=params, timeout=60)
            if response.status_code == 200:
                data = response.json()
                records = data.get("records", [])
                print(f"Records received for {date_str}: {len(records)}")
                all_records.extend(records)
            else:
                print(f"Status code for {date_str}: {response.status_code}")

        except Exception as e:
            print(f"Error on {date_str}: {e}")
            time.sleep(5)

        current_date += timedelta(days=1)
        time.sleep(1)

    # --- S3 UPLOAD LOGIC ---
    if all_records:
        df = pd.DataFrame(all_records)
        print(f"Total records collected: {len(df)}")

        # Convert to CSV in memory (no local file storage needed in Docker)
        csv_buffer = io.StringIO()
        df.to_csv(csv_buffer, index=False)

        # Connect to S3 using the connection you created in Airflow UI
        s3_hook = S3Hook(aws_conn_id='aws_default')
        
        # Consistent pathing for your Lambda/Glue
        bucket_name = 'soybean-mh-raw-vishal'
        file_name = f"soybean_maharashtra_last_15_days_{today.strftime('%Y%m%d')}.csv"
        target_key = f"raw/crop=SOYABEAN/state=MAHARASHTRA/historical_data/{file_name}"

        s3_hook.load_string(
            string_data=csv_buffer.getvalue(),
            key=target_key,
            bucket_name=bucket_name,
            replace=True
        )
        print(f"Successfully ingested to S3: {target_key}")
    else:
        print("No data collected from API. S3 upload skipped.")

# 2. Define the DAG
with DAG(
    'soybean_extraction_ingestion',
    default_args=default_args,
    description='Extracts last 15 days of Soybean data from Agmarknet and pushes to S3',
    schedule_interval=timedelta(days=15), # Runs every 15 days
    catchup=False
) as dag:

    extract_and_ingest = PythonOperator(
        task_id='fetch_and_upload_to_raw',
        python_callable=fetch_agmarknet_to_s3
    )