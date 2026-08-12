"""
Unit and Integration Test Suite for Real-Time Clickstream ELT Pipeline
"""
import unittest
import json
import os
import shutil
import tempfile
from producer import UserSession, generate_event, PRODUCT_CATALOG
from duckdb_loader import load_parquet_to_duckdb


class TestClickstreamProducer(unittest.TestCase):

    def test_session_creation(self):
        session = UserSession()
        self.assertIsNotNone(session.session_id)
        self.assertIsNotNone(session.user_id)
        self.assertIn(session.device_type, ['mobile', 'desktop', 'tablet'])

    def test_event_generation_schema(self):
        session = UserSession()
        event = generate_event(session, 'session_start')
        
        required_keys = [
            'event_id', 'timestamp', 'event_type', 'session_id', 
            'user_id', 'device_type', 'browser', 'country', 'page'
        ]
        for key in required_keys:
            self.assertIn(key, event)
            self.assertIsNotNone(event[key])

    def test_purchase_event_calculation(self):
        session = UserSession()
        prod = PRODUCT_CATALOG[0]
        session.cart_items.append({'product': prod, 'quantity': 2})
        
        event = generate_event(session, 'purchase')
        self.assertEqual(event['event_type'], 'purchase')
        self.assertEqual(event['total_amount'], round(prod['price'] * 2, 2))


class TestDuckDBLoader(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.temp_db = os.path.join(self.temp_dir, "test_clickstream.duckdb")

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_empty_lake_loading(self):
        success = load_parquet_to_duckdb(data_lake_path=self.temp_dir, db_path=self.temp_db)
        self.assertFalse(success)

    def test_parquet_loading_to_duckdb(self):
        try:
            import pandas as pd
            import duckdb
        except ImportError:
            self.skipTest("pandas or duckdb not installed")

        session = UserSession()
        event = generate_event(session, 'session_start')
        df = pd.DataFrame([event])
        parquet_path = os.path.join(self.temp_dir, "sample.parquet")
        df.to_parquet(parquet_path, index=False)

        success = load_parquet_to_duckdb(data_lake_path=self.temp_dir, db_path=self.temp_db)
        self.assertTrue(success)

        con = duckdb.connect(self.temp_db)
        count = con.execute("SELECT COUNT(*) FROM raw.raw_clickstream_events;").fetchone()[0]
        self.assertEqual(count, 1)
        con.close()


if __name__ == '__main__':
    unittest.main()
