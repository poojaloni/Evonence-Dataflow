import unittest
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to
import apache_beam as beam
from src.pipeline.transforms import ParseEvent, ValidateEvent

class TestTransforms(unittest.TestCase):
    def test_parse_event_valid(self):
        with TestPipeline() as p:
            input_data = ['{"event_id": "1", "event_type": "view", "user_id": "u1", "timestamp": "2024-01-01T00:00:00Z"}']
            output = (p | beam.Create(input_data) | beam.ParDo(ParseEvent()))
            
            def check_result(actual):
                actual_event = actual[0]
                self.assertEqual(actual_event['event_id'], '1')
                self.assertIn('_processing_time', actual_event)

            assert_that(output, beam.Map(lambda x: x['event_id']), equal_to(['1']))

    def test_validate_event_missing_field(self):
        with TestPipeline() as p:
            # Missing event_id
            input_data = [{'event_type': 'view', 'user_id': 'u1', 'timestamp': '2024-01-01T00:00:00Z'}]
            results = (p | beam.Create(input_data) | beam.ParDo(ValidateEvent()).with_outputs('invalid', main='valid'))
            
            assert_that(results.invalid, beam.Map(lambda x: x['error']), equal_to(['missing_fields']))

if __name__ == '__main__':
    unittest.main()
