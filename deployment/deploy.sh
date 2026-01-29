#!/bin/bash

# Dataflow Pipeline Deployment Script

set -e  # Exit on error

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

echo -e "${GREEN}=== Dataflow Pipeline Deployment ===${NC}\n"

# Check environment variables
if [ -z "$PROJECT_ID" ]; then
    echo -e "${RED}Error: PROJECT_ID not set${NC}"
    exit 1
fi

# Set default values for variables if not already set
PROJECT_ID=$(gcloud config get-value project)
REGION=us-central1
BUCKET_NAME="${PROJECT_ID}-dataflow-storage"
JOB_NAME="ecommerce-streaming-$(date +%Y%m%d-%H%M%S)"
DATASET_NAME=${DATASET_NAME:-ecommerce_analytics}

echo "Deployment Configuration:"
echo "  Project: $PROJECT_ID"
echo "  Region: $REGION"
echo "  Job Name: $JOB_NAME"
echo "  Bucket: $BUCKET_NAME"
echo ""

# Deploy pipeline
echo -e "${YELLOW}Deploying Dataflow pipeline...${NC}"

# Set PYTHONPATH ONLY for this command to avoid breaking 'bq' or 'gcloud' tools
PYTHONPATH=$PYTHONPATH:$(pwd)/src \
python src/pipeline/streaming_pipeline.py \
    --project=$PROJECT_ID \
    --region=$REGION \
    --input_topic=projects/$PROJECT_ID/topics/ecommerce-events \
    --dlq_topic=projects/$PROJECT_ID/topics/dead-letter-queue \
    --output_dataset=$DATASET_NAME \
    --temp_location=gs://$BUCKET_NAME-temp/temp \
    --staging_location=gs://$BUCKET_NAME/staging \
    --runner=DataflowRunner \
    --job_name=$JOB_NAME \
    --max_num_workers=5 \
    --machine_type=n1-standard-2 \
    --autoscaling_algorithm=THROUGHPUT_BASED \
    --streaming \
    --enable_streaming_engine \
    --setup_file=./setup.py

echo -e "${GREEN}✓ Pipeline deployed!${NC}\n"

echo "Job Details:"
echo "  Job Name: $JOB_NAME"
echo "  Console: https://console.cloud.google.com/dataflow/jobs/$REGION/$JOB_NAME?project=$PROJECT_ID"
echo ""
echo "Monitor the job:"
echo "  gcloud dataflow jobs list --region=$REGION --project=$PROJECT_ID"
echo "  gcloud dataflow jobs show $JOB_NAME --region=$REGION --project=$PROJECT_ID"
echo ""
echo "Generate test data:"
echo "  python src/data_generator/event_generator.py --project=$PROJECT_ID --rate=100"
echo ""
