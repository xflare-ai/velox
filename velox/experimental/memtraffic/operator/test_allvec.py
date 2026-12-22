"""Guarded negative tests of the independent census path."""
import unittest
from unittest.mock import patch

from allvec import checked_replay, reconstruct, validate, v


class Census(unittest.TestCase):
    def setUp(self):
        self.key = (0,'B',0)
        self.mask = v.plan(0,0,False)[2]
        self.rows = [(i,[i]*5) for i in range(221)]
        self.reference = [v.within(list(range(221)),self.mask)]*5

    def test_mutations(self):
        validate(self.key,self.rows,self.mask,self.reference)
        for name,rows in (
            ('missing',self.rows[:-1]), ('duplicate',self.rows+[self.rows[0]]),
            ('range',self.rows[:-1]+[(221,[1]*5)]),
            ('length',[(0,[0]*4)]), ('negative',[(0,[-1]*5)]),
            ('none',[(0,[None]*5)]), ('delta',self.rows[:-1]+[(220,[219]*5)])):
            with self.subTest(name=name), self.assertRaises(ValueError):
                validate(self.key,rows,self.mask,self.reference)
        for mask in (self.mask[::-1], [0]*4, [0,1,2,221], self.mask[:-1]):
            with self.subTest(mask=mask), self.assertRaises(ValueError):
                validate(self.key,self.rows,mask,self.reference)
        for key in ((0,'A',0),(0,'C',0),(-1,'D',0)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate(key,self.rows,self.mask,self.reference)

    def test_truncated(self):
        with self.assertRaisesRegex(ValueError,"census record length"):
            list(reconstruct(bytes(v.BASE+446*704-1),0))

    def test_none_before_within(self):
        with patch('replay.verify',lambda: v.within([None]*221,self.mask)):
            with self.assertRaisesRegex(ValueError,'UNRESOLVED'):
                checked_replay()


if __name__ == '__main__':
    unittest.main()
