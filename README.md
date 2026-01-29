# Advanced Dataflow Streaming Project

## Real-Time E-Commerce Analytics Pipeline

### 🎯 Project Overview

This is an **expert-level, production-ready streaming data pipeline** that processes real-time e-commerce events using Google Cloud Dataflow. It demonstrates advanced streaming concepts including windowing, stateful processing, error handling, and real-time analytics.

**Level**: Expert/Advanced  
**Type**: Real-time Streaming Pipeline  
**Technologies**: Apache Beam, Dataflow, Pub/Sub, BigQuery

---
### Data Flow

```
Pub/Sub (Events) → Dataflow Pipeline → BigQuery Tables
                         ↓
                  Dead Letter Queue
                         ↓
                  Cloud Monitoring
```

### Components

1. **Pub/Sub Topics**
   - `ecommerce-events`: Incoming event stream
   - `dead-letter-queue`: Failed messages

2. **Dataflow Pipeline**
   - Parse & Validate events
   - Windowing (tumbling, sliding, session)
   - Stateful fraud detection
   - Data enrichment with side inputs

3. **BigQuery Tables**
   - `realtime_metrics`: 1-minute aggregations
   - `user_sessions`: Session-based analytics
   - `fraud_alerts`: Suspicious activity detection
   - `dead_letter`: Failed events for debugging

4. **Monitoring**
   - Custom metrics
   - Alerts for anomalies
   - Pipeline health dashboards

---

## 📁 Project Structure

```
advanced-dataflow-streaming/
├── README.md                          # This file
├── IMPLEMENTATION_GUIDE.md            # Step-by-step setup guide
├── architecture_diagram.png           # Architecture visualization
│
├── src/
│   ├── pipeline/
│   │   ├── streaming_pipeline.py     # Main pipeline orchestration
│   │   ├── transforms.py              # Custom DoFn transformations
│   │   ├── windows.py                 # Windowing strategies
│   │   └── fraud_detector.py          # Stateful fraud detection
│   │
│   ├── utils/
│   │   ├── schema.py                  # BigQuery table schemas
│   │   ├── config.py                  # Configuration management
│   │   └── metrics.py                 # Custom metrics
│   │
│   └── data_generator/
│       └── event_generator.py         # Realistic event generator
│
├── tests/
│   ├── unit/
│   │   ├── test_transforms.py         # Unit tests for transforms
│   │   ├── test_windows.py            # Window logic tests
│   │   └── test_fraud_detector.py     # Fraud detection tests
│   │
│   ├── integration/
│   │   └── test_pipeline.py           # Integration tests
│   │
│   └── e2e/
│       └── test_end_to_end.py         # End-to-end validation
│
├── deployment/
│   ├── deploy.sh                      # Deployment automation
│   ├── setup_infrastructure.sh        # GCP resource setup
│   ├── terraform/                     # Infrastructure as Code
│   │   ├── main.tf
│   │   ├── variables.tf
│   │   └── outputs.tf
│   │
│   └── monitoring/
│       ├── dashboards.json            # Cloud Monitoring dashboards
│       └── alerts.yaml                # Alert policies
│
├── sample_data/
│   ├── events.json                    # Sample events
│   └── product_catalog.csv            # Product reference data
│
├── requirements.txt                   # Python dependencies
├── setup.py                          # Package setup
├── pytest.ini                        # Test configuration
└── .gitignore                        # Git ignore rules
```

---

## 🚀 Quick Start

### Prerequisites

- GCP account with billing enabled
- Python 3.9+
- gcloud CLI configured
- $300 free credits (or active billing)

### 1. Clone and Setup

```bash
cd advanced-dataflow-streaming
pip install -r requirements.txt
```

### 2. Configure GCP

```bash
export PROJECT_ID="your-gcp-project-id"
export REGION="us-central1"

# Run infrastructure setup
chmod +x deployment/setup_infrastructure.sh
./deployment/setup_infrastructure.sh
```

### 3. Deploy Pipeline

```bash
chmod +x deployment/deploy.sh
./deployment/deploy.sh
```

### 4. Generate Test Data

```bash
python src/data_generator/event_generator.py \
  --project=$PROJECT_ID \
  --topic=ecommerce-events \
  --rate=100  # events per second
```

### 5. Monitor Results

```bash
# View real-time metrics
bq query --use_legacy_sql=false \
  "SELECT * FROM \`$PROJECT_ID.ecommerce_analytics.realtime_metrics\` 
   ORDER BY window_end DESC LIMIT 10"

# Check fraud alerts
bq query --use_legacy_sql=false \
  "SELECT * FROM \`$PROJECT_ID.ecommerce_analytics.fraud_alerts\` 
   WHERE alert_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)"
```

---

## 🔧 Advanced Features

### 1. Windowing Strategies

**Tumbling Windows** (1-minute, non-overlapping)
- Real-time metrics aggregation
- Event counts, revenue totals
- Active user tracking

**Sliding Windows** (5-minute, 1-minute slide)
- Moving averages
- Trend detection
- Anomaly identification

**Session Windows** (10-minute gap)
- User session tracking
- Session duration analysis
- Conversion funnel metrics

### 2. Stateful Processing

**Fraud Detection**
- Track user velocity (events per minute)
- Detect unusual purchase patterns
- Flag high-value transactions
- Maintain user state across events

**Implementation**:
```python
class FraudDetector(beam.DoFn):
    def process(self, element, state=beam.DoFn.StateParam(...)):
        # Stateful logic for fraud detection
        ...
```

### 3. Error Handling

**Dead Letter Queue Pattern**
- Failed events sent to separate topic
- Retry logic with exponential backoff
- Error categorization and logging
- Manual review and reprocessing

### 4. Side Inputs

**Product Catalog Enrichment**
- Join streaming events with product data
- Add product categories, prices
- Enrich with metadata

### 5. Custom Metrics

- Events processed per second
- Processing latency (p50, p95, p99)
- Error rates by type
- Window completion times

---

## 📊 Data Models

### Input Event

```json
{
  "event_id": "evt_1234567890",
  "event_type": "purchase",
  "user_id": "user_abc123",
  "product_id": "prod_xyz789",
  "timestamp": "2024-01-16T10:30:00.000Z",
  "amount": 99.99,
  "quantity": 2,
  "session_id": "sess_def456",
  "ip_address": "192.168.1.100",
  "user_agent": "Mozilla/5.0...",
  "metadata": {
    "source": "mobile_app",
    "version": "2.1.0"
  }
}
```

### Output Tables

**realtime_metrics**
| Field | Type | Description |
|-------|------|-------------|
| window_start | TIMESTAMP | Window start time |
| window_end | TIMESTAMP | Window end time |
| total_events | INTEGER | Event count |
| total_revenue | FLOAT | Sum of purchases |
| active_users | INTEGER | Unique users |
| avg_order_value | FLOAT | Average purchase |
| events_by_type | JSON | Breakdown by event type |

**user_sessions**
| Field | Type | Description |
|-------|------|-------------|
| session_id | STRING | Session identifier |
| user_id | STRING | User identifier |
| session_start | TIMESTAMP | Session start |
| session_end | TIMESTAMP | Session end |
| duration_seconds | INTEGER | Session length |
| event_count | INTEGER | Events in session |
| total_value | FLOAT | Session revenue |
| converted | BOOLEAN | Purchase made |

**fraud_alerts**
| Field | Type | Description |
|-------|------|-------------|
| alert_id | STRING | Alert identifier |
| user_id | STRING | Flagged user |
| alert_type | STRING | Fraud pattern type |
| alert_time | TIMESTAMP | When detected |
| severity | STRING | HIGH/MEDIUM/LOW |
| details | JSON | Alert metadata |
| event_ids | ARRAY | Related events |

---

## 🧪 Testing

### Run All Tests

```bash
# Unit tests
pytest tests/unit/ -v

# Integration tests
pytest tests/integration/ -v

# End-to-end tests
pytest tests/e2e/ -v

# All tests with coverage
pytest --cov=src --cov-report=html
```

### Test Locally

```bash
# Run with DirectRunner
python src/pipeline/streaming_pipeline.py \
  --runner=DirectRunner \
  --project=$PROJECT_ID \
  --input_topic=projects/$PROJECT_ID/topics/ecommerce-events \
  --output_dataset=ecommerce_analytics
```

---

## 📈 Monitoring

### View Dataflow Job

1. Go to [Dataflow Console](https://console.cloud.google.com/dataflow)
2. Click on your job
3. View execution graph, metrics, logs

### Custom Dashboards

```bash
# Import monitoring dashboard
gcloud monitoring dashboards create \
  --config-from-file=deployment/monitoring/dashboards.json
```

### Set Up Alerts

```bash
# Create alert policies
gcloud alpha monitoring policies create \
  --notification-channels=CHANNEL_ID \
  --config-from-file=deployment/monitoring/alerts.yaml
```

---

## 💰 Cost Optimization

**Estimated Costs** (2 hours runtime):
- Pub/Sub: $0.04 (1M messages)
- Dataflow: $0.80 (2 workers)
- BigQuery: $0.05 (storage + queries)
- **Total**: ~$0.90

**Optimization Tips**:
- Use autoscaling: `--autoscaling_algorithm=THROUGHPUT_BASED`
- Set max workers: `--max_num_workers=5`
- Use streaming inserts efficiently
- Clean up old data with table expiration

---

## 🔍 Troubleshooting

### Common Issues

**High Latency**
- Increase worker count
- Check for data skew
- Optimize window sizes

**Out of Memory**
- Increase machine type
- Reduce batch sizes
- Check for state accumulation

**Failed Messages**
- Review dead letter queue
- Check schema validation
- Verify BigQuery permissions

### Debug Commands

```bash
# View pipeline logs
gcloud logging read "resource.type=dataflow_step" --limit=50

# Check dead letter queue
gcloud pubsub subscriptions pull dead-letter-queue-sub --limit=10

# Query failed events
bq query "SELECT * FROM \`$PROJECT_ID.ecommerce_analytics.dead_letter\` LIMIT 10"
```

---

## 📚 Learning Resources

- [Apache Beam Programming Guide](https://beam.apache.org/documentation/programming-guide/)
- [Dataflow Streaming](https://cloud.google.com/dataflow/docs/concepts/streaming-pipelines)
- [Windowing in Beam](https://beam.apache.org/documentation/programming-guide/#windowing)
- [Stateful Processing](https://beam.apache.org/documentation/programming-guide/#state-and-timers)

---

## 🎓 What You'll Learn

✅ Streaming pipeline architecture  
✅ Windowing strategies (tumbling, sliding, session)  
✅ Stateful processing with DoFn  
✅ Error handling patterns  
✅ Side inputs for enrichment  
✅ Custom metrics and monitoring  
✅ Production deployment  
✅ Testing strategies  

---

## 📝 License

This project is for educational purposes.

---

## 🤝 Contributing

This is a learning project. Feel free to:
- Extend with new features
- Optimize performance
- Add more test cases
- Improve documentation

---

**Ready to build real-time data pipelines? Let's get started!** 🚀

See [IMPLEMENTATION_GUIDE.md](./IMPLEMENTATION_GUIDE.md) for detailed setup instructions.
