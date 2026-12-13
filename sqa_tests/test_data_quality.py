"""Negative tests: acceptance gates, invalid values, quarantine and no publication."""
import csv
from smartstock_pipeline.transform import TransformationError, run_transformation
from smartstock_pipeline.validate_contract import validate_outputs, ContractValidationError
from .common import DatabaseCase, HEADERS, rows, read_json, write_json


class DataQualityTests(DatabaseCase):
    def _corrupt(self, table, change, source_check=False):
        self.seed()
        batch = self.extract()
        paths = {t:batch / f'{t}.csv' for t in HEADERS}
        with paths[table].open(encoding='utf-8', newline='') as f:
            data = list(csv.reader(f))
        change(data)
        with paths[table].open('w', encoding='utf-8', newline='') as f:
            csv.writer(f).writerows(data)
        if source_check:
            from smartstock_pipeline.db import connect
            with connect(self.config) as db:
                with self.assertRaises(ContractValidationError) as exc:
                    validate_outputs(paths, db)
        else:
            with self.assertRaises(ContractValidationError) as exc:
                validate_outputs(paths)
        return str(exc.exception).lower()

    def test_Q001_duplicate_primary_key(self):
        self.assertIn('duplicate primary key', self._corrupt('products_materials', lambda r:r.append(r[1][:])))

    def test_Q002_orphan_foreign_key(self):
        self.assertIn('foreign key', self._corrupt('inventory', lambda r:r[1].__setitem__(1,'99999')))

    def test_Q003_integer_overflow(self):
        self.assertIn('integer', self._corrupt('inventory', lambda r:r[1].__setitem__(2,'2147483648')))

    def test_Q004_missing_csv_record(self):
        self.assertIn('row count', self._corrupt('stock_movements', lambda r:r.pop(), True))

    def test_Q005_unapproved_marker_blocks_transformation(self):
        self.seed()
        batch = self.extract()
        (batch / 'handover_ready.json').unlink()
        out = self.root / 'denied'
        with self.assertRaises(TransformationError):
            run_transformation(batch, out, self.config_path, self.state,
                               log_dir=self.root / 'stage2-logs')
        self.assertFalse(out.exists())

    def test_Q006_manifest_count_mismatch_blocks_transformation(self):
        self.seed()
        batch = self.extract()
        path = batch / 'extraction_metadata.json'
        m = read_json(path)
        m['extracted_row_counts']['inventory'] += 1
        write_json(path,m)
        out = self.root / 'denied'
        with self.assertRaises(TransformationError):
            run_transformation(batch, out, self.config_path, self.state,
                               log_dir=self.root / 'stage2-logs')
        self.assertFalse(out.exists())

    def test_Q007_quarantine_negative_price_and_hold_batch(self):
        self.seed()
        self.sql("INSERT INTO products_materials VALUES (3,'Invalid','SQA',-1.00,2,'active',NULL)")
        out = self.transform(self.extract(),expected='MANUAL REVIEW')
        q = rows(out / 'quarantine.csv')
        self.assertEqual(len(q),1)
        self.assertEqual((q[0]['source_record_id'],q[0]['rule_id']),('3','C-03'))
        self.assertFalse((self.state / 'reference_state.json').exists())

    def test_Q008_order_total_mismatch_requires_review(self):
        self.seed()
        self.sql('UPDATE orders SET total_amount=26.00 WHERE order_id=1')
        out = self.transform(self.extract(),expected='MANUAL REVIEW')
        checks = {c['check_id']:c for c in read_json(out / 'validation_report.json')['checks']}
        self.assertEqual(checks['V-11']['result'],'FAIL')
        self.assertEqual(checks['V-11']['discrepancy_count'],1)
        self.assertFalse((self.state / 'reference_state.json').exists())
