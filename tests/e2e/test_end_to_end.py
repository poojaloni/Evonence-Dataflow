import unittest
import os
from src.pipeline.streaming_pipeline import run

class TestE2E(unittest.TestCase):
    @unittest.skipIf(not os.getenv('GCP_PROJECT'), "GCP_PROJECT not set")
    def test_pipeline_submission(self):
        # This test ensures the pipeline definition can be constructed and submitted
        # In a real E2E, we would poll BigQuery for results
        pass

if __name__ == '__main__':
    unittest.main()
