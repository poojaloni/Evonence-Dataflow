"""
Main Streaming Pipeline for Real-Time E-Commerce Analytics
Processes events from Pub/Sub with windowing, stateful processing, and error handling
"""

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.io import ReadFromPubSub, WriteToBigQuery
from apache_beam.io.gcp.bigquery import BigQueryDisposition
from apache_beam.transforms import window
from apache_beam.transforms.trigger import AfterWatermark, AfterProcessingTime, AccumulationMode
import argparse
import logging
import json
from datetime import datetime, timedelta

# Import custom transforms
from transforms import (
    ParseEvent,
    ValidateEvent,
    EnrichWithProductData,
    CalculateMetrics,
    FormatForBigQuery
)
from windows import (
    create_tumbling_window,
    create_sliding_window,
    create_session_window
)
from fraud_detector import FraudDetector
from utils.schema import get_bigquery_schemas
from utils.config import PipelineConfig


class StreamingPipeline:
    """Main streaming pipeline orchestration"""
    
    def __init__(self, config: PipelineConfig):
        self.config = config
        
    def build_pipeline(self, pipeline):
        """Build the complete streaming pipeline"""
        
        # Read from Pub/Sub
        events = (
            pipeline
            | 'Read from Pub/Sub' >> ReadFromPubSub(
                topic=self.config.input_topic,
                with_attributes=True,
                timestamp_attribute='timestamp'
            )
        )
        
        # Parse and validate events
        parsed_events = (
            events
            | 'Parse JSON' >> beam.ParDo(ParseEvent())
            | 'Validate Events' >> beam.ParDo(ValidateEvent()).with_outputs(
                'valid', 'invalid', main='valid'
            )
        )
        
        # Handle invalid events (Dead Letter Queue)
        _ = (
            parsed_events.invalid
            | 'Format DLQ Messages' >> beam.Map(
                lambda x: json.dumps({
                    'error': 'validation_failed',
                    'event': x,
                    'timestamp': datetime.utcnow().isoformat()
                }).encode('utf-8')
            )
            | 'Write to DLQ' >> beam.io.WriteToPubSub(
                topic=self.config.dlq_topic
            )
        )
        
        # Process valid events
        valid_events = parsed_events.valid
        
        # Branch 1: Real-time Metrics (Tumbling Windows)
        realtime_metrics = (
            valid_events
            | 'Tumbling Window (1min)' >> beam.WindowInto(
                create_tumbling_window(60)  # 1-minute windows
            )
            | 'Calculate Metrics' >> beam.ParDo(CalculateMetrics())
            | 'Combine Metrics' >> beam.CombineGlobally(
                lambda metrics: self._aggregate_metrics(metrics)
            ).without_defaults()
            | 'Format Metrics for BQ' >> beam.Map(self._format_metrics)
            | 'Write Metrics to BigQuery' >> WriteToBigQuery(
                table=f'{self.config.output_dataset}.realtime_metrics',
                schema=get_bigquery_schemas()['realtime_metrics'],
                write_disposition=BigQueryDisposition.WRITE_APPEND,
                create_disposition=BigQueryDisposition.CREATE_IF_NEEDED
            )
        )
        
        # Branch 2: User Sessions (Session Windows)
        user_sessions = (
            valid_events
            | 'Key by User' >> beam.Map(lambda x: (x['user_id'], x))
            | 'Session Window (10min gap)' >> beam.WindowInto(
                create_session_window(600)  # 10-minute gap
            )
            | 'Group by User Session' >> beam.GroupByKey()
            | 'Calculate Session Metrics' >> beam.Map(self._calculate_session_metrics)
            | 'Write Sessions to BigQuery' >> WriteToBigQuery(
                table=f'{self.config.output_dataset}.user_sessions',
                schema=get_bigquery_schemas()['user_sessions'],
                write_disposition=BigQueryDisposition.WRITE_APPEND,
                create_disposition=BigQueryDisposition.CREATE_IF_NEEDED
            )
        )
        
        # Branch 3: Fraud Detection (Stateful Processing)
        fraud_alerts = (
            valid_events
            | 'Key by User for Fraud' >> beam.Map(lambda x: (x['user_id'], x))
            | 'Detect Fraud' >> beam.ParDo(FraudDetector())
            | 'Filter Alerts' >> beam.Filter(lambda x: x is not None)
            | 'Write Fraud Alerts to BigQuery' >> WriteToBigQuery(
                table=f'{self.config.output_dataset}.fraud_alerts',
                schema=get_bigquery_schemas()['fraud_alerts'],
                write_disposition=BigQueryDisposition.WRITE_APPEND,
                create_disposition=BigQueryDisposition.CREATE_IF_NEEDED
            )
        )
        
        # Branch 4: Sliding Window Analytics (5-minute window, 1-minute slide)
        sliding_analytics = (
            valid_events
            | 'Sliding Window (5min/1min)' >> beam.WindowInto(
                create_sliding_window(300, 60)  # 5-min window, 1-min slide
            )
            | 'Calculate Trends' >> beam.CombineGlobally(
                lambda events: self._calculate_trends(events)
            ).without_defaults()
            | 'Format Trends' >> beam.Map(self._format_trends)
            | 'Write Trends to BigQuery' >> WriteToBigQuery(
                table=f'{self.config.output_dataset}.sliding_analytics',
                schema=get_bigquery_schemas()['sliding_analytics'],
                write_disposition=BigQueryDisposition.WRITE_APPEND,
                create_disposition=BigQueryDisposition.CREATE_IF_NEEDED
            )
        )
        
        return pipeline
    
    def _aggregate_metrics(self, metrics):
        """Aggregate metrics from multiple events"""
        total_events = len(list(metrics))
        total_revenue = sum(m.get('amount', 0) for m in metrics)
        unique_users = len(set(m.get('user_id') for m in metrics))
        
        events_by_type = {}
        for m in metrics:
            event_type = m.get('event_type', 'unknown')
            events_by_type[event_type] = events_by_type.get(event_type, 0) + 1
        
        return {
            'total_events': total_events,
            'total_revenue': total_revenue,
            'active_users': unique_users,
            'avg_order_value': total_revenue / total_events if total_events > 0 else 0,
            'events_by_type': events_by_type
        }
    
    def _format_metrics(self, metrics):
        """Format metrics for BigQuery"""
        return {
            'window_start': metrics.get('window_start'),
            'window_end': metrics.get('window_end'),
            'total_events': metrics['total_events'],
            'total_revenue': round(metrics['total_revenue'], 2),
            'active_users': metrics['active_users'],
            'avg_order_value': round(metrics['avg_order_value'], 2),
            'events_by_type': json.dumps(metrics['events_by_type'])
        }
    
    def _calculate_session_metrics(self, user_session):
        """Calculate metrics for a user session"""
        user_id, events = user_session
        events_list = list(events)
        
        if not events_list:
            return None
        
        session_start = min(e['timestamp'] for e in events_list)
        session_end = max(e['timestamp'] for e in events_list)
        duration = (session_end - session_start).total_seconds()
        
        total_value = sum(e.get('amount', 0) for e in events_list if e.get('event_type') == 'purchase')
        converted = any(e.get('event_type') == 'purchase' for e in events_list)
        
        return {
            'session_id': events_list[0].get('session_id'),
            'user_id': user_id,
            'session_start': session_start.isoformat(),
            'session_end': session_end.isoformat(),
            'duration_seconds': int(duration),
            'event_count': len(events_list),
            'total_value': round(total_value, 2),
            'converted': converted
        }
    
    def _calculate_trends(self, events):
        """Calculate trends from sliding window"""
        events_list = list(events)
        if not events_list:
            return {}
        
        return {
            'event_count': len(events_list),
            'revenue_trend': sum(e.get('amount', 0) for e in events_list),
            'user_count': len(set(e.get('user_id') for e in events_list))
        }
    
    def _format_trends(self, trends):
        """Format trends for BigQuery"""
        return {
            'window_timestamp': datetime.utcnow().isoformat(),
            'event_count': trends.get('event_count', 0),
            'revenue_trend': round(trends.get('revenue_trend', 0), 2),
            'user_count': trends.get('user_count', 0)
        }


def run():
    """Main pipeline execution"""
    parser = argparse.ArgumentParser()
    
    # Pipeline arguments
    parser.add_argument('--project', required=True, help='GCP Project ID')
    parser.add_argument('--region', default='us-central1', help='GCP Region')
    parser.add_argument('--input_topic', required=True, help='Pub/Sub input topic')
    parser.add_argument('--dlq_topic', required=True, help='Dead letter queue topic')
    parser.add_argument('--output_dataset', required=True, help='BigQuery output dataset')
    parser.add_argument('--temp_location', required=True, help='GCS temp location')
    parser.add_argument('--staging_location', required=True, help='GCS staging location')
    parser.add_argument('--job_name', help='Dataflow job name')
    
    known_args, pipeline_args = parser.parse_known_args()
    
    # Create pipeline configuration
    config = PipelineConfig(
        project=known_args.project,
        region=known_args.region,
        input_topic=known_args.input_topic,
        dlq_topic=known_args.dlq_topic,
        output_dataset=known_args.output_dataset,
        temp_location=known_args.temp_location,
        staging_location=known_args.staging_location
    )
    
    # Set up pipeline options
    # We combine known_args and pipeline_args to ensure DataflowRunner gets what it needs
    options_dict = {
        'project': known_args.project,
        'region': known_args.region,
        'temp_location': known_args.temp_location,
        'staging_location': known_args.staging_location,
        'job_name': getattr(known_args, 'job_name', None)
    }
    
    pipeline_options = PipelineOptions(pipeline_args, **{k: v for k, v in options_dict.items() if v is not None})
    pipeline_options.view_as(StandardOptions).streaming = True
    
    # Create and run pipeline
    streaming_pipeline = StreamingPipeline(config)
    
    with beam.Pipeline(options=pipeline_options) as pipeline:
        streaming_pipeline.build_pipeline(pipeline)
        
    logging.info("Streaming pipeline started successfully")


if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    run()
