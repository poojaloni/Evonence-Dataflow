# 🛠️ Granular Step-by-Step Implementation Guide

Follow these small, specific steps to implement the **Advanced Dataflow Streaming Project** from scratch within Cloud Shell.

---

## 📂 Phase 1: Storing Code in Cloud Shell Editor

### Step 1: Open Cloud Shell Editor
1.  In the GCP Console, click the **Activate Cloud Shell** icon (`>_`) in the top right.
2.  Once the terminal opens, look for the **"Open Editor"** button (pencil icon) in the Cloud Shell toolbar. Click it.
3.  This opens a VS Code-like editor in your browser. This is where you will "store" and view your files.

### Step 2: Create the Project Folder
1.  In the terminal (below the editor), create your main folder:
    ```bash
    mkdir advanced-dataflow-streaming
    cd advanced-dataflow-streaming
    ```

### Step 3: Uploading All Files
Since you have the code files locally on your computer:
1.  In the Cloud Shell Editor **Explorer** (left side), right-click the `advanced-dataflow-streaming` folder you just created.
2.  Select **"Upload..."**.
3.  Select **all files and subfolders** from your local `advanced-dataflow-streaming` directory.
    - *Tip: If you have many files, it's easier to zip them locally, upload the `.zip`, and run `unzip files.zip` in the terminal.*

---

## 🏗️ Phase 2: Running the Code (Infrastructure)

### Step 4: Configure the Environment
In the Cloud Shell terminal, run these three commands to tell GCP who you are:
```bash
# 1. Set the Project ID
export PROJECT_ID=$(gcloud config get-value project)

# 2. Set the Region
export REGION="us-central1"

# 3. Set your bucket name (must be unique)
export BUCKET_NAME="${PROJECT_ID}-dataflow-storage"
```

### Step 5: Run the Infrastructure Setup
This script creates your "Virtual Hardware" (Topics, BigQuery, etc.):
```bash
# 1. Give the script permission to run
chmod +x deployment/setup_infrastructure.sh

# 2. Execute it
./deployment/setup_infrastructure.sh
```
**Wait approx 2 minutes** until you see "Setup Complete!".

---

## 🚀 Phase 3: Launching the Data Pipeline

### Step 6: Deploy to Dataflow
Now we start the actual "Processing Brain":
```bash
# 1. Give the script permission
chmod +x deployment/deploy.sh

# 2. Start the pipeline
./deployment/deploy.sh
```

### Step 7: How the Pipeline Works (The Logic)
Once you run Step 6, this is what's happening behind the scenes:
1.  **Pub/Sub** acts as the "Inbox" (waiting for events).
2.  **Dataflow** starts "Workers" (Virtual Machines).
3.  The Workers install the code from `src/pipeline/streaming_pipeline.py`.
4.  The pipeline waits in a **Streaming state** for data to arrive.

---

## 🧪 Phase 4: Checking & Verifying (Is it working?)

### Step 8: Open the Dataflow Interface
1.  In the GCP Search Bar at the top, type **"Dataflow"** and click **Jobs**.
2.  Click on your job (e.g., `ecommerce-streaming-...`).
3.  **Check for Circles**: You should see a graph with green checkmarks or rotating circles. This means the engine is running!

### Step 9: Start the "Heartbeat" (Data Generator)
Your pipeline is currently waiting for data. Let's send some:
1.  In the Cloud Shell terminal, run:
    ```bash
    python3 src/data_generator/event_generator.py --project=$PROJECT_ID --rate 5 --fraud
    ```
2.  You will see lines like `Published 100 events...` appearing in the terminal.

### Step 10: Final Verification (BigQuery)
1.  Open **BigQuery** from the GCP menu.
2.  In the Explorer, find your project -> `ecommerce_analytics`.
3.  Click on the `realtime_metrics` table.
4.  Click the **"Preview"** tab.
    - **Success!** If you see rows of data with timestamps and revenue, your pipeline is working!
    - Also check `fraud_alerts` to see if the generator's "bad behavior" was caught.

---

## 💡 Pro-Tip: The "Two-Terminal" Method
To make it easier, open **two terminal tabs** in Cloud Shell:
- **Terminal 1**: Use this to run the `deploy.sh`.
- **Terminal 2**: Use this to keep the `event_generator.py` running in the background while you check BigQuery.
