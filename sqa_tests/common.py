"""Shared independent test fixtures. Only a runner-created, disposable DB is used."""
import csv
import hashlib
import json
import os
import re
import tempfile
import unittest
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import psycopg
from smartstock_pipeline.db import DatabaseConfig, connect
from smartstock_pipeline.run_pipeline import run_pipeline
from smartstock_pipeline.incremental_pipeline import run_incremental_pipeline
from smartstock_pipeline.transform import run_transformation

# Independent expected contract, not generated from the implementation.
HEADERS = {
    'products_materials': 'product_id product_name category unit_price reorder_level status updated_at'.split(),
    'inventory': 'inventory_id product_id quantity_on_hand reorder_level last_updated'.split(),
    'orders': 'order_id customer_id order_date status total_amount'.split(),
    'order_items': 'order_item_id order_id product_id quantity unit_price'.split(),
    'stock_movements': 'movement_id product_id movement_type quantity movement_date reference_id'.split(),
}
OUTPUTS = {
    'dim_product', 'dim_order', 'fact_order_item', 'fact_inventory_snapshot',
    'fact_stock_movement', 'agg_monthly_product_demand', 'agg_monthly_order_sales',
    'agg_monthly_product_movement', 'agg_annual_stock_in',
}
CONFIG = {
    'reporting_timezone': 'Asia/Manila', 'source_timezone': 'UTC',
    'order_status_map': {'delivered': 'DELIVERED', 'cancelled': 'CANCELLED'},
    'eligible_sales_statuses': ['DELIVERED'],
    'movement_type_map': {'in': 'IN', 'out': 'OUT'},
    'rejection_threshold': 0.01, 'fast_moving_min_monthly_quantity': 2,
}

def rows(path):
    with path.open(encoding='utf-8', newline='') as f:
        return list(csv.DictReader(f))


def read_json(path):
    return json.loads(path.read_text(encoding='utf-8'))


def write_json(path, data):
    path.write_text(json.dumps(data), encoding='utf-8')
    path.chmod(0o600)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def equivalent(actual, expected):
    if expected is None:
        return actual == ''
    if isinstance(expected, Decimal):
        return Decimal(actual) == expected
    if isinstance(expected, datetime):
        return datetime.fromisoformat(actual) == expected
    if isinstance(expected, date):
        return date.fromisoformat(actual) == expected
    if isinstance(expected, int):
        return int(actual) == expected
    return actual == expected


class DatabaseCase(unittest.TestCase):
    def setUp(self):
        self.config = DatabaseConfig.from_env()
        c = self.config
        # Require a unique runner-owned database AND an independent guard token.
        token = os.environ.get('SQA_DISPOSABLE_TOKEN', '')
        if (c.host != '127.0.0.1' or c.port != 15432 or c.user != 'smartstock_sqa'
                or not re.fullmatch(r'smartstock_sqa_[0-9a-f]{12}', c.dbname)
                or not re.fullmatch(r'[0-9a-f]{32}', token)):
            raise RuntimeError('Refusing to test without the isolated SQA runner.')
        with connect(c) as db:
            marker = db.execute('SELECT token FROM sqa_guard').fetchone()
            if marker != (token,):
                raise RuntimeError('Disposable database guard mismatch.')
            db.execute(Path('db/schema.sql').read_text(encoding='utf-8'))
            db.execute('''TRUNCATE order_items, stock_movements, inventory, orders,
                products_materials, pipeline_extraction_pending_row_state,
                pipeline_extraction_pending_run, pipeline_extraction_row_state,
                pipeline_extraction_watermark''')
        tmp = tempfile.TemporaryDirectory(prefix='smartstock-sqa-')
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        env = patch.dict(os.environ, {'SMARTSTOCK_LOG_DIR': str(self.root / 'logs')})
        env.start()
        self.addCleanup(env.stop)
        self.config_path = self.root / 'config.json'
        write_json(self.config_path, CONFIG)
        self.state = self.root / 'state'

    def sql(self, statement, params=None):
        with connect(self.config) as db:
            db.execute(statement, params)

    def seed(self):
        # Deliberately varied synthetic values. Sales total agrees with line items.
        with connect(self.config) as db:
            db.execute("""INSERT INTO products_materials VALUES
                (1,%s,' glass ',10.00,2,'active','2026-10-01 00:00:00.123456'),
                (2,'Panel','hardware',5.00,NULL,'active',NULL)""",
                ('  Caf\u00e9, "glass"\nline  ',))
            db.execute("""INSERT INTO inventory VALUES
                (1,1,0,2,NULL),(2,1,2,2,NULL),(3,1,3,2,NULL),(4,2,4,NULL,NULL)""")
            db.execute("""INSERT INTO orders VALUES
                (1,NULL,'2026-10-01','delivered',25.00),
                (2,8,'2026-10-02','cancelled',99.00)""")
            db.execute("""INSERT INTO order_items VALUES
                (1,1,1,2,10.00),(2,1,2,1,5.00),(3,2,1,9,11.00)""")
            db.execute("""INSERT INTO stock_movements VALUES
                (1,1,'in',7,'2026-10-31 20:30:00',NULL),
                (2,1,'out',3,'2026-10-31 20:35:00',1)""")

    def seed_volume(self, n):
        with connect(self.config) as db:
            db.execute("INSERT INTO products_materials SELECT i,'Item '||i,'SQA',10.00,2,'active',NULL FROM generate_series(1,%s) i", (n,))
            db.execute("INSERT INTO inventory SELECT i,i,5,2,NULL FROM generate_series(1,%s) i", (n,))
            db.execute("INSERT INTO orders SELECT i,NULL,DATE '2026-10-01','delivered',20.00 FROM generate_series(1,%s) i", (n,))
            db.execute("INSERT INTO order_items SELECT i,i,i,2,10.00 FROM generate_series(1,%s) i", (n,))
            db.execute("INSERT INTO stock_movements SELECT i,i,'in',5,TIMESTAMP '2026-10-01 00:00:00',NULL FROM generate_series(1,%s) i", (n,))

    def extract(self, name='extracted', incremental=False):
        dest = self.root / name
        if incremental:
            run_incremental_pipeline(dest, self.config)
        else:
            # Two legacy exporters read the environment, so retain runner settings.
            run_pipeline(dest, self.config)
        self.assertTrue((dest / 'handover_ready.json').is_file())
        self.assertEqual(read_json(dest / 'acceptance.json')['acceptance_status'], 'APPROVED')
        return dest

    def transform(self, batch, name='transformed', expected='APPROVED'):
        dest = self.root / name
        result = run_transformation(
            batch, dest, self.config_path, self.state, log_dir=self.root / 'stage2-logs'
        )
        self.assertEqual(result['status'], expected)
        self.assertEqual((dest / 'handover_ready.json').exists(), expected == 'APPROVED')
        return dest

    def compare_source(self, batch):
        with connect(self.config) as db:
            for table, headers in HEADERS.items():
                with (batch / f'{table}.csv').open(encoding='utf-8', newline='') as f:
                    reader = csv.reader(f)
                    self.assertEqual(next(reader), headers)
                    actual = list(reader)
                expected = db.execute(f"SELECT {','.join(headers)} FROM {table} ORDER BY 1").fetchall()
                self.assertEqual(len(actual), len(expected), table)
                for i, (a, e) in enumerate(zip(actual, expected), 1):
                    self.assertEqual(len(a), len(e), (table, i))
                    self.assertTrue(all(equivalent(x,y) for x,y in zip(a,e)), (table,i))
