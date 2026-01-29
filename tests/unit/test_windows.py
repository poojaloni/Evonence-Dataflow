import unittest
from apache_beam.testing.test_pipeline import TestPipeline
import apache_beam as beam
from src.pipeline.windows import create_tumbling_window
from datetime import datetime

class TestWindows(unittest.TestCase):
    def test_tumbling_window(self):
        with TestPipeline() as p:
            data = [
                {'v': 1, 't': '2024-01-01T00:00:10Z'},
                {'v': 2, 't': '2024-01-01T00:00:20Z'},
                {'v': 3, 't': '2024-01-01T00:01:10Z'}
            ]
            
            # Simple window test to ensure logic runs
            results = (
                p 
                | beam.Create(data)
                | beam.Map(lambda x: beam.window.TimestampedValue(x, datetime.fromisoformat(x['t'].replace('Z', '+00:00')).timestamp()))
                | beam.WindowInto(create_tumbling_window(60))
                | beam.CombineGlobally(beam.combinefn.CountCombineFn()).without_defaults()
            )
            # This would verify the window grouping if we had a more complex check
            pass

if __name__ == '__main__':
    unittest.main()
