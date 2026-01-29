# 📂 Advanced Dataflow Streaming: Upload & Folder Structure

To ensure the project runs successfully in Cloud Shell, you must upload the files exactly as shown below. 

### 🏗️ Required Directory Structure
Your root folder in Cloud Shell should be `advanced-dataflow-streaming/`. Inside it, the structure **must** look like this:

```text
advanced-dataflow-streaming/
├── README.md
├── MASTER_IMPLEMENTATION_GUIDE.md
├── GRANULAR_STEPS_GUIDE.md
├── requirements.txt
├── setup.py
├── pytest.ini
├── .gitignore
├── architecture_diagram.png
│
├── src/
│   ├── pipeline/
│   │   ├── streaming_pipeline.py
│   │   ├── transforms.py
│   │   ├── windows.py
│   │   └── fraud_detector.py
│   ├── utils/
│   │   ├── schema.py
│   │   ├── config.py
│   │   └── metrics.py
│   └── data_generator/
│       └── event_generator.py
│
├── deployment/
│   ├── deploy.sh
│   ├── setup_infrastructure.sh
│   ├── terraform/
│   │   └── main.tf
│   └── monitoring/
│       ├── dashboards.json
│       └── alerts.yaml
│
├── tests/
│   ├── unit/
│   │   ├── test_transforms.py
│   │   ├── test_windows.py
│   │   └── test_fraud_detector.py
│   ├── integration/
│   │   └── test_pipeline.py
│   └── e2e/
│       └── test_end_to_end.py
│
└── sample_data/
    ├── events.json
    └── product_catalog.csv
```

---

### 📄 Complete File Checklist (Upload All of These)

#### 🔸 Root Files
1.  `README.md`
2.  `MASTER_IMPLEMENTATION_GUIDE.md`
3.  `GRANULAR_STEPS_GUIDE.md`
4.  `requirements.txt`
5.  `setup.py`
6.  `pytest.ini`
7.  `.gitignore`
8.  `architecture_diagram.png`

#### 🔸 Source Code (`src/`)
-   **pipeline/**: `streaming_pipeline.py`, `transforms.py`, `windows.py`, `fraud_detector.py`
-   **utils/**: `schema.py`, `config.py`, `metrics.py`
-   **data_generator/**: `event_generator.py`

#### 🔸 Deployment & Infra (`deployment/`)
-   `deploy.sh`
-   `setup_infrastructure.sh`
-   **terraform/**: `main.tf`
-   **monitoring/**: `dashboards.json`, `alerts.yaml`

#### 🔸 Testing (`tests/`)
-   **unit/**: `test_transforms.py`, `test_windows.py`, `test_fraud_detector.py`
-   **integration/**: `test_pipeline.py`
-   **e2e/**: `test_end_to_end.py`

#### 🔸 Data (`sample_data/`)
-   `events.json`
-   `product_catalog.csv`

---

### 💡 Pro-Tip for Uploading
Instead of uploading each file one by one, follow this:
1.  On your local computer, **Right-click** the `advanced-dataflow-streaming` folder -> **"Compress"** or **"Send to Compressed (zipped) folder"**.
2.  In Cloud Shell terminal, run: `mkdir advanced-dataflow-streaming`.
3.  Use the **"Upload"** feature to upload the `.zip` file into that folder.
4.  Run `unzip [your_file_name].zip` in the terminal.
This will perfectly recreate the folder structure automatically!
