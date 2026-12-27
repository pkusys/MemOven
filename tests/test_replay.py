"""Check the supplied experiment matrix and policy scaling."""
import unittest

import dataset as d
import experiment as ex
import figures


class MatrixTests(unittest.TestCase):
    def test_matrix(self):
        rows = [row for name in d.PRESETS for row in ex.matrix(name)]
        self.assertEqual(len(rows),30)
        self.assertEqual(len({(r['case'],r['config']) for r in rows}),30)
        self.assertEqual(len({r['input_sha256'] for r in rows}),6)
        self.assertEqual(sum(r['replay_s'] for r in rows),18040*60)
        self.assertEqual(len(figures.required([7,8,9,10])),6)
        self.assertEqual(len(figures.required([12])),6)
        self.assertEqual(len(figures.required([7,12])),10)
        self.assertEqual(ex.bounds(d.load('3h4'),5),(120,125))
        self.assertEqual(ex.bounds(d.load('24h16'),None),(0,86400))
        for seconds in [0,-1,10801]:
            with self.assertRaisesRegex(ValueError,'measured seconds'):
                ex.bounds(d.load('3h16'),seconds)
        for workers in range(1,17):
            for row in ex.cases():
                cfg = dict(line.split() for line in ex.policy(row,workers).splitlines())
                self.assertEqual((cfg['hard_mib'],int(cfg['capacity_kb'])),('30517',int(row['capacity_gb'])*10**6))
                if cfg['policy']=='oven':
                    self.assertEqual(int(cfg['margin_bytes']),max(1,round(4613734400*workers/16)))
