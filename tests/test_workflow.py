"""Expand and read the supplied three-hour R1 input."""
from pathlib import Path
import tempfile
import unittest

import dataset as d
import experiment as ex


class Local(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory(dir=d.ROOT)
        self.addCleanup(work.cleanup)
        self.tmp = Path(work.name)


class InputTests(Local):
    def test_format_and_carry(self):
        """Verify the full R1 window, including its inherited charges."""
        cfg = d.load('3h16')
        spec = cfg['sources']['r1']
        path = self.tmp/'trace'
        self.assertEqual(d.write_replay(cfg, 'r1', path), cfg['sources']['r1']['expected'])
        with path.open('rb') as src:
            warm, end, roster, n, carry, offset = ex.header(src)
            self.assertEqual((len(roster), warm, end, carry), (spec['function_count'], 120000000, 10920000000,
                              spec['expected']['carry_in_charges']))
            src.seek(offset+n*d.CALL.size)
            leases = list(d.FEE.iter_unpack(src.read(d.FEE.size*carry)))
            self.assertEqual(len(leases), carry)
            self.assertTrue(leases)
            self.assertTrue(all(t == 0 and dur > 0 and kb > 0 for t, dur, kb in leases))
        self.assertEqual(d.CALL.size, 24)
        self.assertEqual(d.FEE.size, 20)
