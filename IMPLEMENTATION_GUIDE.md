# Implementation Guide: Real-Time E-Commerce Analytics

This guide provides step-by-step instructions to implement the Advanced Dataflow Streaming project.

## 📋 Prerequisites

1.  **Google Cloud Project**: You need an active GCP project.
2.  **Billing Enabled**: Dataflow and Pub/Sub require billing to be active.
3.  **Google Cloud SDK**: Install and initialize `gcloud`.
4.  **Python 3.9+**: Ensure Python is installed locally.

---

## 🛠️ Phase 1: Environment Setup

### 1.1 Configure GCloud
Open your terminal and run:
```bash
gcloud auth login
gcloud config set project [YOUR_PROJECT_ID]
```

### 1.2 Enable APIs
Enable the necessary services:
```bash
gcloud services enable dataflow.googleapis.com \
                       pubsub.googleapis.com \
                       bigquery.googleapis.com \
                       storage.googleapis.com
```

### 1.3 Local Environment
```bash
cd advanced-dataflow-streaming
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt
pip install -e .
```

---

## 🏗️ Phase 2: Infrastructure Creation

### 2.1 Automated Setup
Run the provided setup script to create Pub/Sub topics, BigQuery datasets, and GCS buckets:
```bash
export PROJECT_ID=$(gcloud config get-value project)
chmod +x deployment/setup_infrastructure.sh
./deployment/setup_infrastructure.sh
```

---

## 🚀 Phase 3: Pipeline Deployment

### 3.1 Verify Deployment Script
The `deployment/deploy.sh` script automates the submission to Dataflow. Review it to ensure the variables match your environment.

### 3.2 Submit the Job
```bash
chmod +x deployment/deploy.sh
./deployment/deploy.sh
```

### 3.3 Verify in Console
1.  Go to the [GCP Dataflow Console](https://console.cloud.google.com/dataflow/jobs).
2.  You should see a job named `ecommerce-streaming-[TIMESTAMP]` with a status of "Starting" or "Running".

---

## 🧪 Phase 4: Testing & Validation

### 4.1 Generate Live Traffic
Start the event generator to pump data into Pub/Sub:
```bash
python src/data_generator/event_generator.py --project=$PROJECT_ID --rate 5 --fraud
```

### 4.2 Validate BigQuery Data
Check if data is reaching the tables:
```sql
-- Check Real-time Metrics
SELECT * FROM `ecommerce_analytics.realtime_metrics` ORDER BY window_end DESC LIMIT 10;

-- Check Fraud Alerts
SELECT * FROM `ecommerce_analytics.fraud_alerts` ORDER BY alert_time DESC;
```

### 4.3 Run Automated Tests
```bash
pytest tests/unit
```

---

## 📈 Phase 5: Monitoring

1.  **Dataflow Interface**: Monitor the execution graph for bottlenecks.
2.  **Cloud Logging**: Use `resource.type="dataflow_step"` to filter logs.
3.  **Metrics**: Check custom metrics in the "Cloud Monitoring" dashboard.

---

## 🧹 Phase 6: Cleanup
To avoid ongoing costs, delete the resources when finished:
```bash
# Delete the Dataflow Job from the Console
# Then run:
gsutil -m rm -r gs://$PROJECT_ID-dataflow
bq rm -r -f $PROJECT_ID:ecommerce_analytics
gcloud pubsub topics delete ecommerce-events
gcloud pubsub topics delete dead-letter-queue
```
