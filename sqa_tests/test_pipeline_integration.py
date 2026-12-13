"""Actual Stage 1 -> Stage 2 handover and incremental state tests."""
from smartstock_pipeline.transform import TransformationError, run_transformation
from .common import DatabaseCase, OUTPUTS, rows, read_json, digest


class PipelineIntegrationTests(DatabaseCase):
    def test_I001_real_handover_lineage(self):
        self.seed()
        batch = self.extract(incremental=True)
        out = self.transform(batch)
        parent = read_json(batch / 'extraction_metadata.json')['pipeline_run_id']
        manifest = read_json(out / 'manifest.json')
        self.assertEqual(manifest['parent_run_id'],parent)
        self.assertEqual(read_json(out / 'handover_ready.json')['parent_run_id'],parent)
        self.assertEqual(read_json(self.state / 'reference_state.json')['last_parent_run_id'],parent)

    def test_I002_incremental_date_change_and_deletion_recompute(self):
        self.seed()
        self.transform(self.extract('baseline',incremental=True),'base-out')
        self.sql("UPDATE orders SET order_date='2026-11-03',total_amount=20.00 WHERE order_id=1")
        self.sql('DELETE FROM order_items WHERE order_item_id=2')
        delta = self.extract('delta',incremental=True)
        out = self.transform(delta,'delta-out')
        self.assertEqual(rows(delta / 'deletions.csv'),[{'table_name':'order_items','record_id':'2'}])
        self.assertEqual(rows(out / 'agg_monthly_order_sales.csv'),[
            {'order_month':'2026-11','order_count':'1','sales_amount':'20.00'}])
        self.assertEqual({r['order_item_id'] for r in rows(out / 'fact_order_item.csv')},{'1','3'})
        self.assertEqual({r['order_month'] for r in rows(out / 'agg_monthly_product_demand.csv')},{'2026-11'})

    def test_I003_unchanged_delta_does_not_duplicate_totals(self):
        self.seed()
        first = self.transform(self.extract('baseline',incremental=True),'base-out')
        delta = self.extract('unchanged',incremental=True)
        second = self.transform(delta,'unchanged-out')
        for name in OUTPUTS:
            self.assertEqual(digest(first / (name+'.csv')),digest(second / (name+'.csv')),name)

    def test_I004_existing_output_is_not_overwritten(self):
        self.seed()
        batch = self.extract()
        out = self.transform(batch)
        before = digest(out / 'manifest.json')
        with self.assertRaises(TransformationError):
            run_transformation(batch, out, self.config_path, self.state,
                               log_dir=self.root / 'stage2-logs')
        self.assertEqual(digest(out / 'manifest.json'),before)
