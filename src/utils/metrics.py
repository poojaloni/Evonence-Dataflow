"""
Custom Metrics for Pipeline Monitoring
"""

import apache_beam as beam
from apache_beam.metrics import Metrics


class PipelineMetrics:
    """Custom metrics for monitoring pipeline health"""
    
    def __init__(self):
        # Counters
        self.events_processed = Metrics.counter('pipeline', 'events_processed')
        self.events_failed = Metrics.counter('pipeline', 'events_failed')
        self.fraud_alerts_generated = Metrics.counter('pipeline', 'fraud_alerts')
        self.dlq_messages = Metrics.counter('pipeline', 'dlq_messages')
        
        # Distributions
        self.processing_latency = Metrics.distribution('pipeline', 'processing_latency_ms')
        self.event_size = Metrics.distribution('pipeline', 'event_size_bytes')
        
    def increment_processed(self):
        """Increment processed events counter"""
        self.events_processed.inc()
    
    def increment_failed(self):
        """Increment failed events counter"""
        self.events_failed.inc()
    
    def increment_fraud_alerts(self):
        """Increment fraud alerts counter"""
        self.fraud_alerts_generated.inc()
    
    def increment_dlq(self):
        """Increment DLQ messages counter"""
        self.dlq_messages.inc()
    
    def record_latency(self, latency_ms):
        """Record processing latency"""
        self.processing_latency.update(int(latency_ms))
    
    def record_event_size(self, size_bytes):
        """Record event size"""
        self.event_size.update(size_bytes)
