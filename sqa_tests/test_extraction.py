"""Stage 1: independent source-to-output assertions against real PostgreSQL."""
from decimal import Decimal
from .common import DatabaseCase, HEADERS, rows, digest


class ExtractionTests(DatabaseCase):
    def test_E001_exact_source_rows_and_headers(self):
        self.seed()
        batch = self.extract()
        self.compare_source(batch)
        self.assertEqual(sum(len(rows(batch / f'{t}.csv')) for t in HEADERS), 13)

    def test_E002_null_unicode_and_timestamp_preservation(self):
        self.seed()
        batch = self.extract()
        p = rows(batch / 'products_materials.csv')
        self.assertEqual(p[0]['product_name'], '  Caf\u00e9, "glass"\nline  ')
        self.assertEqual(p[0]['updated_at'].split('.')[-1], '123456')
        self.assertEqual(p[1]['updated_at'], '')
        self.assertEqual(p[1]['reorder_level'], '')
        self.assertEqual(rows(batch / 'orders.csv')[0]['customer_id'], '')

    def test_E003_unconstrained_decimal_precision(self):
        self.seed()
        self.sql('UPDATE orders SET total_amount=123456789012.3456 WHERE order_id=1')
        self.sql('UPDATE order_items SET quantity=1.125 WHERE order_item_id=1')
        batch = self.extract()
        self.assertEqual(Decimal(rows(batch / 'orders.csv')[0]['total_amount']), Decimal('123456789012.3456'))
        self.assertEqual(Decimal(rows(batch / 'order_items.csv')[0]['quantity']), Decimal('1.125'))

    def test_E004_empty_source_exports_headers_only(self):
        batch = self.extract()
        self.compare_source(batch)
        for table in HEADERS:
            self.assertEqual(rows(batch / f'{table}.csv'), [])
