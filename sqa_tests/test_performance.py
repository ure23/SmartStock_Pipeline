"""Measured extraction workload and repeatability; no invented SLA."""
from time import perf_counter
from .common import DatabaseCase, HEADERS, rows, digest


class PerformanceTests(DatabaseCase):
    def _benchmark(self,n):
        self.seed_volume(n)
        start = perf_counter()
        batch = self.extract()
        elapsed = perf_counter()-start
        self.compare_source(batch)
        print(f'BENCHMARK extraction rows={n*5} seconds={elapsed:.4f} rows_per_second={n*5/elapsed:.2f}',flush=True)

    def test_P001_5000_records(self):
        self._benchmark(1000)

    def test_P002_50000_records(self):
        self._benchmark(10000)

    def test_P003_250000_records(self):
        self._benchmark(50000)

    def test_P004_repeatable_full_snapshot(self):
        self.seed_volume(1000)
        a = self.extract('one')
        b = self.extract('two')
        for name in HEADERS:
            self.assertEqual(digest(a / (name+'.csv')),digest(b / (name+'.csv')),name)
