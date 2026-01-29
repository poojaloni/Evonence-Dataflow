"""
Pipeline Configuration Management
"""

import os
from dataclasses import dataclass
from typing import Optional


@dataclass
class PipelineConfig:
    """Pipeline configuration"""
    
    # GCP Settings
    project: str
    region: str = 'us-central1'
    
    # Pub/Sub Topics
    input_topic: str = ''
    dlq_topic: str = ''
    
    # BigQuery Settings
    output_dataset: str = 'ecommerce_analytics'
    
    # GCS Locations
    temp_location: str = ''
    staging_location: str = ''
    
    # Pipeline Settings
    max_num_workers: int = 5
    machine_type: str = 'n1-standard-2'
    autoscaling_algorithm: str = 'THROUGHPUT_BASED'
    
    # Window Settings
    tumbling_window_seconds: int = 60  # 1 minute
    sliding_window_seconds: int = 300  # 5 minutes
    sliding_window_period: int = 60  # 1 minute
    session_gap_seconds: int = 600  # 10 minutes
    
    # Fraud Detection Thresholds
    max_events_per_minute: int = 50
    max_purchase_amount: float = 10000.0
    velocity_threshold: int = 10
    
    def __post_init__(self):
        """Validate and set defaults"""
        if not self.input_topic:
            self.input_topic = f'projects/{self.project}/topics/ecommerce-events'
        
        if not self.dlq_topic:
            self.dlq_topic = f'projects/{self.project}/topics/dead-letter-queue'
        
        if not self.temp_location:
            self.temp_location = f'gs://{self.project}-dataflow/temp'
        
        if not self.staging_location:
            self.staging_location = f'gs://{self.project}-dataflow/staging'
    
    @classmethod
    def from_env(cls):
        """Create config from environment variables"""
        return cls(
            project=os.getenv('GCP_PROJECT', ''),
            region=os.getenv('GCP_REGION', 'us-central1'),
            input_topic=os.getenv('INPUT_TOPIC', ''),
            dlq_topic=os.getenv('DLQ_TOPIC', ''),
            output_dataset=os.getenv('OUTPUT_DATASET', 'ecommerce_analytics'),
            temp_location=os.getenv('TEMP_LOCATION', ''),
            staging_location=os.getenv('STAGING_LOCATION', ''),
        )
    
    def to_pipeline_args(self):
        """Convert to pipeline arguments list"""
        return [
            f'--project={self.project}',
            f'--region={self.region}',
            f'--temp_location={self.temp_location}',
            f'--staging_location={self.staging_location}',
            f'--max_num_workers={self.max_num_workers}',
            f'--machine_type={self.machine_type}',
            f'--autoscaling_algorithm={self.autoscaling_algorithm}',
        ]


# Default configuration
DEFAULT_CONFIG = PipelineConfig(
    project='your-project-id',
    region='us-central1'
)
