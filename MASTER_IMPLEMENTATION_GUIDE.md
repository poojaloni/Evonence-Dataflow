# 🏆 Master Implementation Guide: Advanced E-Commerce Streaming Pipeline

This guide provides the complete, end-to-end steps to implement your expert-level Dataflow pipeline using a **Google Cloud Skills Boost** (Qwiklabs) environment or your own GCP project.

---

## 📅 Phase 1: Environment Preparation (10 Minutes)

### 1.1 Start Your GCP Lab
1.  Go to [Google Cloud Skills Boost](https://www.cloudskillsboost.google/).
2.  Search for and start the lab: **"Streaming Data Processing: Streaming Data Pipelines" (GSP063)**.
3.  Log in to the **Google Cloud Console** using the provided credentials.

### 1.2 Open Cloud Shell
1.  Click the **Activate Cloud Shell** icon (>_) in the top right.
2.  Wait for the terminal to provision.

### 1.3 Prepare Your Code
In Cloud Shell, you need to get your project files. Since we've already created them locally, the easiest way is to upload the folder:
1.  Click the three-dot menu (⋮) in the Cloud Shell toolbar.
2.  Select **Upload** -> **Folder**.
3.  Choose your `advanced-dataflow-streaming` folder.

---

## 🏗️ Phase 2: Project & Infrastructure Setup (15 Minutes)

### 2.1 Set Environment Variables
In Cloud Shell, run:
```bash
export PROJECT_ID=$(gcloud config get-value project)
export REGION="us-central1"
export BUCKET_NAME="${PROJECT_ID}-dataflow"
```

### 2.2 Initialize Python Environment
It's recommended to skip local Apache Beam installation in Cloud Shell (due to time limits) and let Dataflow handle it via the worker.
```bash
cd advanced-dataflow-streaming
# Ensure we have the latest pip
python3 -m pip install --upgrade pip
```

### 2.3 Run the Infrastructure Script
This script creates your **Pub/Sub topic**, **BigQuery Dataset**, **BigQuery Tables**, and **Storage Buckets**.
```bash
chmod +x deployment/setup_infrastructure.sh
./deployment/setup_infrastructure.sh
```

---

## 🚀 Phase 3: Pipeline Deployment (10 Minutes)

### 3.1 Deploy to Dataflow
Run the deployment script. This will submit your job to the Dataflow service. It uses the `setup.py` file to tell Dataflow which dependencies to install on the workers.
```bash
chmod +x deployment/deploy.sh
./deployment/deploy.sh
```

### 3.2 Monitor the Job Launch
1.  In the GCP Console, search for **Dataflow**.
2.  Click on **Jobs**.
3.  You should see your job `ecommerce-streaming-...` with a status of **Running**.
4.  Click on the job name to see the **Execution Graph**. You'll see nodes for:
    -   Read from Pub/Sub
    -   Tumbling Window (1min)
    -   Session Window (10min)
    -   Fraud Detector (Stateful)

---

## 🧪 Phase 4: Data Generation & Testing (20 Minutes)

### 4.1 Start the Real-time Event Stream
Now we need to feed data into the pipeline. Open a **new tab** in Cloud Shell and run:
```bash
cd advanced-dataflow-streaming
python3 src/data_generator/event_generator.py --project=$PROJECT_ID --rate 10 --fraud
```
*Note: The `--fraud` flag will occasionally inject suspicious patterns (like 15 events/sec or $15,000 purchases) to test your stateful detector.*

### 4.2 Verify Real-time Metrics (BigQuery)
Go to the **BigQuery** console and run this query to see your 1-minute aggregations:
```sql
SELECT
  window_start,
  window_end,
  total_events,
  total_revenue,
  active_users
FROM
  `ecommerce_analytics.realtime_metrics`
ORDER BY
  window_end DESC;
```

### 4.3 Verify Fraud Alerts
Check if the stateful detector caught the "fraudulent" events we injected:
```sql
SELECT
  alert_time,
  user_id,
  alert_type,
  severity,
  details
FROM
  `ecommerce_analytics.fraud_alerts`
ORDER BY
  alert_time DESC;
```

---

## 🛡️ Phase 5: Advanced Features & Monitoring

### 5.1 Check the Dead Letter Queue (DLQ)
If you want to test error handling, try sending a "bad" (non-JSON) message to the topic:
```bash
gcloud pubsub topics publish ecommerce-events --message="This is not JSON"
```
Then check the `dead_letter` table or the `dead-letter-queue` topic to see it handled safely.

### 5.2 View Custom Metrics
In the Dataflow job page, click the **Pipeline Metrics** tab. Look for your custom counters:
-   `events_processed`
-   `fraud_alerts_generated`

---

## 🧹 Phase 6: Cleanup (Crucial)
If you are NOT in a temporary lab, you MUST delete resources to avoid charges:
1.  **Stop the Dataflow Job**: In the Dataflow console, click **Stop** -> **Cancel**.
2.  **Delete Resources**:
    ```bash
    gcloud pubsub topics delete ecommerce-events
    gcloud pubsub topics delete dead-letter-queue
    bq rm -r -f $PROJECT_ID:ecommerce_analytics
    gsutil -m rm -r gs://$BUCKET_NAME
    ```

---

## 💡 Troubleshooting Tips

-   **Job Fails Immediately**: Check the **Logs** tab in Dataflow. It's usually a permission issue or a missing GCS bucket.
-   **No Data in BigQuery**: Ensure your `event_generator.py` is actually running and sending messages to the **correct topic**.
-   **Quota Errors**: If the lab is busy, you might hit CPU quotas. Dataflow might take a few minutes to scale up.
