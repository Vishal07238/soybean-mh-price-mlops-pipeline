# Soybean Price MLOps Pipeline (Maharashtra)

An automated, end-to-end Data Engineering and Machine Learning pipeline to predict Soybean modal prices across all 36 districts of Maharashtra. 

---

## Project Overview
This project addresses price volatility in Maharashtra's agricultural markets—the largest soybean producer in India. By automating the journey from raw Government API data to a trained Machine Learning model, this pipeline provides actionable price forecasts.

### Key Features
* **Automated Ingestion:** Airflow DAG fetches 15-day batch updates from the Agmarknet API.
* **Medallion Architecture:** Data flows through **Bronze** (Raw CSV), **Silver** (Cleaned Parquet), and **Gold** (Feature Engineered) S3 layers.
* **Event-Driven ETL:** S3 event notifications trigger AWS Lambda to invoke high-performance **AWS Glue (PySpark)** jobs.
* **MLOps Ready:** Continuous integration of new data with automated feature engineering (Harvest flags, MSP ratios, and price lags).
* **Advanced Forecasting:** SageMaker utilizes **XGBoost** and **LSTM** models trained on a 16-year historical dataset.

---

## Technical Architecture
1.  **Orchestration:** Apache Airflow (Running in Docker)
2.  **Storage:** Amazon S3 (Data Lake)
3.  **Compute:** AWS Glue (Serverless Spark), AWS Lambda
4.  **Analytics:** Amazon Athena (Presto-based SQL queries)
5.  **Machine Learning:** Amazon SageMaker & MLflow (Model Tracking)

---

## The Data Journey (Medallion Architecture)
* **Bronze Layer:** Raw API response stored as CSV with timestamps.
* **Silver Layer:** Cleaned data (Schema enforcement, deduplication, and Type casting) stored as Partitioned Parquet. 
    * *Note:* Uses Crawler Table Level 4 partitioning for optimized Athena queries.
* **Gold Layer:** ML-ready features including:
    * **Seasonality:** Indicators for Oct-Nov harvest peaks.
    * **Policy Impact:** Correlation with the Minimum Support Price (MSP).
    * **Time-Series:** 7-day and 30-day rolling price averages (Price Lags).

---

## Architecture Diagram

![alt text](<Architecture diagram.png>)

## Project Structure
```text
├── airflow/                 # Dockerized Airflow DAGs for API ingestion
├── aws_glue/                # PySpark scripts (Silver & Gold transformations)
├── lambda/                  # Python-based S3 trigger for Glue jobs
├── sagemaker/               # ML training notebooks & evaluation scripts
├── .gitignore               # Protection for AWS keys and local data
├── requirements.txt         # Project dependencies
└── README.md                # Project documentation
 How to Run
1. Setup Local Environment
Clone the repository and install dependencies to your virtual environment:

Bash
python -m venv venv
source venv/bin/activate  # On Windows use `.\venv\Scripts\activate`
pip install -r requirements.txt
2. Start Orchestration
Ensure Docker Desktop is running, then launch the ingestion pipeline:

Bash
cd airflow
docker-compose up -d
3. Cloud Configuration & Cleanup
Configure your AWS CLI: aws configure.

Athena Fix: Ensure the Glue Crawler is set to Table Level 4 and "Create a single schema for each S3 path" is enabled to avoid duplicate column metadata errors.

4. Model Retraining
While the data pipeline is automated, model retraining is triggered manually to optimize compute costs. Point the SageMaker training job to the Gold S3 bucket to incorporate the latest 15-day batch with the 16-year historical data.

 Business Logic
The model incorporates "Soybean Intelligence":

Supply Peaks: Prices historically dip during Oct-Nov; the model accounts for this supply surge via Harvest Flags.

Price Floors: The model monitors proximity to the Govt MSP (₹4,892 for 2024-25) as a support level.

Momentum: Uses lag features to capture short-term market trends across Mandis like Latur and Amravati.

Developed as a Portfolio Project to demonstrate expertise in Cloud Architecture, Data Engineering, and MLOps.