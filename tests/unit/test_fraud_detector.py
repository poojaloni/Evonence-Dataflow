import unittest
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to
import apache_beam as beam
from src.pipeline.fraud_detector import FraudDetector
import json

class TestFraudDetector(unittest.TestCase):
    def test_high_amount_alert(self):
        with TestPipeline() as p:
            high_value_event = {
                'event_id': 'e1',
                'event_type': 'purchase',
                'user_id': 'u1',
                'amount': 20000.0,
                'timestamp': '2024-01-01T00:00:00Z'
            }
            
            results = (
                p 
                | beam.Create([('u1', high_value_event)]) 
                | beam.ParDo(FraudDetector())
            )
            
            assert_that(results, beam.Map(lambda x: x['alert_type']), equal_to(['HIGH_AMOUNT']))

if __name__ == '__main__':
    unittest.main()
