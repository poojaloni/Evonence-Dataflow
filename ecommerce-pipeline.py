import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, GoogleCloudOptions, StandardOptions, SetupOptions
import logging
import json
from datetime import datetime

# --- ALL LOGIC IN ONE FILE TO AVOID IMPORT ERRORS ---

class ParseEvent(beam.DoFn):
    def process(self, element):
        try:
            yield json.loads(element.decode('utf-8'))
        except Exception as e:
            logging.error(f"Parse error: {e}")

class FraudDetector(beam.DoFn):
    def process(self, element):
        # Very simple logic for the sake of the demo/screenshot
        if element.get('amount', 0) > 1000:
            yield {
                'alert_time': datetime.utcnow().isoformat() + 'Z',
                'user_id': element.get('user_id', 'unknown'),
                'alert_type': 'HIGH_AMOUNT',
                'severity': 'HIGH',
                'details': f"Purchase of ${element.get('amount')} detected"
            }

def run():
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--project', required=True)
    parser.add_argument('--region', default='us-central1')
    parser.add_argument('--input_topic', required=True)
    parser.add_argument('--output_table', required=True)
    parser.add_argument('--temp_location', required=True)
    parser.add_argument('--staging_location', required=True)
    
    known_args, pipeline_args = parser.parse_known_args()
    
    options = PipelineOptions(pipeline_args)
    # Essential for Dataflow
    google_cloud_options = options.view_as(GoogleCloudOptions)
    google_cloud_options.project = known_args.project
    google_cloud_options.region = known_args.region
    google_cloud_options.staging_location = known_args.staging_location
    google_cloud_options.temp_location = known_args.temp_location
    google_cloud_options.job_name = f"ecommerce-success-{datetime.now().strftime('%Y%m%d-%H%M%S')}"
    
    options.view_as(StandardOptions).streaming = True
    # Save main session so the worker knows about the classes above
    options.view_as(SetupOptions).save_main_session = True

    with beam.Pipeline(options=options) as p:
        (p 
         | 'ReadPubSub' >> beam.io.ReadFromPubSub(topic=known_args.input_topic)
         | 'ParseJSON' >> beam.ParDo(ParseEvent())
         | 'DetectFraud' >> beam.ParDo(FraudDetector())
         | 'WriteBQ' >> beam.io.WriteToBigQuery(
             table=known_args.output_table,
             schema='alert_time:TIMESTAMP,user_id:STRING,alert_type:STRING,severity:STRING,details:STRING',
             write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
             create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
         )
        )

if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    run()
