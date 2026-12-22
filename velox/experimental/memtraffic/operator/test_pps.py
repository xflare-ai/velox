import unittest
from fractions import Fraction as F
from pathlib import Path
import sys

from pps import Systematic, relative, sizes, uniform, v


class Designs(unittest.TestCase):
    def test_five(self):
        y = [1,0,0,0,0]
        for m,var in ((2,F(3,2)),(4,F(1,4))):
            design = Systematic([1]*5,m)
            self.assertEqual(design.pi,[F(m,5)]*5)
            self.assertEqual(design.variance(y),var)
            self.assertEqual(uniform(y,m),var)
            self.assertEqual(design.variance([0]*5),0)
            self.assertEqual(design.variance([1]*5),0)

    def test_unequal(self):
        design = Systematic([2,1,1,1,1],2)
        self.assertEqual(design.pi,[F(2,3)]+[F(1,3)]*4)
        self.assertEqual(design.variance([1,0,0,0,0]),F(1,2))
        self.assertEqual(design.variance([2,1,1,1,1]),0)

    def test_boundaries(self):
        self.assertEqual(Systematic([2,1,1],2).pi[0],1)
        for weights in ([0,0],[3,1,1]):
            with self.assertRaises(ValueError):
                Systematic(weights,2)
        self.assertIsNone(Systematic([1,0,1],2).variance([1,1,1]))
        self.assertIsNone(relative(0,0))
        self.assertIsNone(relative(None,2))
        self.assertEqual(relative(0,1),0)

    def test_uniform(self):
        y = list(range(221))
        self.assertEqual(uniform(y,4),v.within(y,[0,1,2,3])[2])

    def test_pin(self):
        data = bytearray(path.read_bytes())
        sizes(data)
        data[0] ^= 1
        with self.assertRaises(ValueError):
            sizes(data)


if __name__ == '__main__':
    path = Path(sys.argv.pop())
    unittest.main()
