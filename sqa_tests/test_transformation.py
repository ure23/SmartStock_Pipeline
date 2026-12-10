"""Stage 2: business-rule expectations defined independently of production logic."""
from decimal import Decimal
from .common import DatabaseCase, OUTPUTS, rows, read_json, digest


class TransformationTests(DatabaseCase):
    def test_T001_text_cleaning_and_line_calculation(self):
        self.seed()
        out = self.transform(self.extract())
        product = rows(out / 'dim_product.csv')[0]
        self.assertEqual(product['product_name'], 'Caf\u00e9, "glass"\nline')
        self.assertEqual(product['category'], 'glass')
        facts = {r['order_item_id']: r for r in rows(out / 'fact_order_item.csv')}
        self.assertEqual(Decimal(facts['1']['line_amount']), Decimal('20.00'))
        self.assertEqual(Decimal(facts['2']['line_amount']), Decimal('5.00'))
        self.assertEqual(facts['1']['order_status'], 'DELIVERED')
        self.assertEqual(facts['1']['order_date'], '2026-10-01')

    def test_T002_sales_excludes_cancelled_and_counts_orders_once(self):
        self.seed()
        out = self.transform(self.extract())
        self.assertEqual(rows(out / 'agg_monthly_order_sales.csv'), [
            {'order_month':'2026-10', 'order_count':'1', 'sales_amount':'25.00'}])
        demand = {r['product_id']: r for r in rows(out / 'agg_monthly_product_demand.csv')}
        self.assertEqual(demand['1']['quantity_sold'], '2')
        self.assertEqual(demand['1']['movement_class'], 'FAST_MOVING')
        self.assertEqual(demand['2']['quantity_sold'], '1')
        self.assertEqual(demand['2']['movement_class'], 'SLOW_MOVING')
        self.assertEqual(len(read_json(out / 'exclusion_audit.json')), 2)

    def test_T003_inventory_boundaries(self):
        self.seed()
        out = self.transform(self.extract())
        levels = {r['inventory_id']:r['stock_level'] for r in rows(out / 'fact_inventory_snapshot.csv')}
        self.assertEqual(levels, {'1':'OUT_OF_STOCK','2':'LOW_STOCK','3':'IN_STOCK','4':'UNCLASSIFIED'})

    def test_T004_timezone_month_boundary_and_movement_totals(self):
        self.seed()
        out = self.transform(self.extract())
        self.assertEqual(rows(out / 'agg_monthly_product_movement.csv'), [
            {'movement_month':'2026-11','product_id':'1','quantity_in':'7','quantity_out':'3'}])
        self.assertEqual(rows(out / 'agg_annual_stock_in.csv'), [
            {'movement_year':'2026','product_id':'1','quantity_in':'7'}])

    def test_T005_nine_output_contracts_and_manifest_hashes(self):
        self.seed()
        out = self.transform(self.extract())
        manifest = read_json(out / 'manifest.json')
        for name in OUTPUTS:
            path = out / (name+'.csv')
            record = manifest['output_manifest'][path.name]
            self.assertEqual(record['rows'], len(rows(path)))
            self.assertEqual(record['sha256'], digest(path))
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(out.stat().st_mode & 0o777, 0o700)
