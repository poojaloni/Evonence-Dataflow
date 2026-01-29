#!/bin/bash

# GCP Infrastructure Setup Script
# Creates all required GCP resources for the streaming pipeline

set -e  # Exit on error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${GREEN}=== GCP Infrastructure Setup ===${NC}\n"

# Check required environment variables
if [ -z "$PROJECT_ID" ]; then
    echo -e "${RED}Error: PROJECT_ID environment variable not set${NC}"
    echo "Usage: export PROJECT_ID=your-project-id"
    exit 1
fi

REGION=${REGION:-us-central1}
DATASET_NAME=${DATASET_NAME:-ecommerce_analytics}
BUCKET_NAME=${BUCKET_NAME:-${PROJECT_ID}-dataflow}

echo "Configuration:"
echo "  Project ID: $PROJECT_ID"
echo "  Region: $REGION"
echo "  Dataset: $DATASET_NAME"
echo "  Bucket: $BUCKET_NAME"
echo ""

# Set project
echo -e "${YELLOW}Setting GCP project...${NC}"
gcloud config set project $PROJECT_ID

# Enable required APIs
echo -e "${YELLOW}Enabling required APIs...${NC}"
gcloud services enable dataflow.googleapis.com
gcloud services enable bigquery.googleapis.com
gcloud services enable pubsub.googleapis.com
gcloud services enable storage.googleapis.com
gcloud services enable compute.googleapis.com
echo -e "${GREEN}✓ APIs enabled${NC}\n"

# Create Pub/Sub topics
echo -e "${YELLOW}Creating Pub/Sub topics...${NC}"
gcloud pubsub topics create ecommerce-events --quiet || echo "Topic already exists"
gcloud pubsub topics create dead-letter-queue --quiet || echo "Topic already exists"

# Create subscriptions for monitoring
gcloud pubsub subscriptions create ecommerce-events-sub \
    --topic=ecommerce-events \
    --ack-deadline=60 \
    --quiet || echo "Subscription already exists"

gcloud pubsub subscriptions create dlq-sub \
    --topic=dead-letter-queue \
    --ack-deadline=60 \
    --quiet || echo "Subscription already exists"

echo -e "${GREEN}✓ Pub/Sub topics created${NC}\n"

# Create GCS bucket
echo -e "${YELLOW}Creating Cloud Storage bucket...${NC}"
gsutil mb -l $REGION gs://$BUCKET_NAME/ 2>/dev/null || echo "Bucket already exists"
gsutil mb -l $REGION gs://$BUCKET_NAME-temp/ 2>/dev/null || echo "Temp bucket already exists"
echo -e "${GREEN}✓ GCS buckets created${NC}\n"

# Create BigQuery dataset
echo -e "${YELLOW}Creating BigQuery dataset...${NC}"
bq mk --dataset --location=$REGION $PROJECT_ID:$DATASET_NAME 2>/dev/null || echo "Dataset already exists"

# Create BigQuery tables
echo -e "${YELLOW}Creating BigQuery tables...${NC}"

# Realtime metrics table
bq mk --table $PROJECT_ID:$DATASET_NAME.realtime_metrics \
    window_start:TIMESTAMP,window_end:TIMESTAMP,total_events:INTEGER,total_revenue:FLOAT,active_users:INTEGER,avg_order_value:FLOAT,events_by_type:STRING \
    2>/dev/null || echo "realtime_metrics table already exists"

# User sessions table
bq mk --table $PROJECT_ID:$DATASET_NAME.user_sessions \
    session_id:STRING,user_id:STRING,session_start:TIMESTAMP,session_end:TIMESTAMP,duration_seconds:INTEGER,event_count:INTEGER,total_value:FLOAT,converted:BOOLEAN \
    2>/dev/null || echo "user_sessions table already exists"

# Fraud alerts table
bq mk --table $PROJECT_ID:$DATASET_NAME.fraud_alerts \
    alert_id:STRING,user_id:STRING,alert_type:STRING,severity:STRING,alert_time:TIMESTAMP,details:STRING,event_ids:STRING \
    2>/dev/null || echo "fraud_alerts table already exists"

# Sliding analytics table
bq mk --table $PROJECT_ID:$DATASET_NAME.sliding_analytics \
    window_timestamp:TIMESTAMP,event_count:INTEGER,revenue_trend:FLOAT,user_count:INTEGER \
    2>/dev/null || echo "sliding_analytics table already exists"

# Dead letter table
bq mk --table $PROJECT_ID:$DATASET_NAME.dead_letter \
    error_type:STRING,error_message:STRING,failed_event:STRING,timestamp:TIMESTAMP,retry_count:INTEGER \
    2>/dev/null || echo "dead_letter table already exists"

echo -e "${GREEN}✓ BigQuery tables created${NC}\n"

# Grant permissions to Dataflow service account
echo -e "${YELLOW}Setting up IAM permissions...${NC}"
PROJECT_NUMBER=$(gcloud projects describe $PROJECT_ID --format="value(projectNumber)")
SERVICE_ACCOUNT="$PROJECT_NUMBER-compute@developer.gserviceaccount.com"

gcloud projects add-iam-policy-binding $PROJECT_ID \
    --member="serviceAccount:$SERVICE_ACCOUNT" \
    --role="roles/dataflow.worker" \
    --quiet

gcloud projects add-iam-policy-binding $PROJECT_ID \
    --member="serviceAccount:$SERVICE_ACCOUNT" \
    --role="roles/storage.objectAdmin" \
    --quiet

gcloud projects add-iam-policy-binding $PROJECT_ID \
    --member="serviceAccount:$SERVICE_ACCOUNT" \
    --role="roles/bigquery.dataEditor" \
    --quiet

gcloud projects add-iam-policy-binding $PROJECT_ID \
    --member="serviceAccount:$SERVICE_ACCOUNT" \
    --role="roles/pubsub.editor" \
    --quiet

echo -e "${GREEN}✓ IAM permissions configured${NC}\n"

# Summary
echo -e "${GREEN}=== Setup Complete! ===${NC}\n"
echo "Resources created:"
echo "  ✓ Pub/Sub topics: ecommerce-events, dead-letter-queue"
echo "  ✓ GCS buckets: gs://$BUCKET_NAME, gs://$BUCKET_NAME-temp"
echo "  ✓ BigQuery dataset: $DATASET_NAME"
echo "  ✓ BigQuery tables: 5 tables created"
echo "  ✓ IAM permissions: Configured for Dataflow"
echo ""
echo "Next steps:"
echo "  1. Review deployment/deploy.sh"
echo "  2. Run: ./deployment/deploy.sh"
echo "  3. Generate test data: python src/data_generator/event_generator.py --project=$PROJECT_ID"
echo ""
