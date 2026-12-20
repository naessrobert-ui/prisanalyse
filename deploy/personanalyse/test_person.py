from personanalyse import *
import unittest

class Test(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        build(self.db,[['123','2025','SELSKAP','1000','600','120','500','','50','62'],
                       ['123','2025','KONSERN','9000','600','120','500','','50','62']])
        self.tax=[dict(aar=2025,formue=3000,inntekt=900,skatt=310,postnummer='5000')]
        self.r=(2025,'123','Test AS','5000 Bergen',80,100,'A','Test Navn')
    def result_for(self,*rows):
        return analyse(self.db,self.tax,rows)['years'][0]
    def test_values(self):
        c=self.result_for(self.r)['companies'][0]
        self.assertEqual(c['account']['profit']*c['share'],400)
        self.assertIsNone(c['account']['div'])
    def test_block(self):
        self.tax[0]['postnummer']='1234'
        self.assertTrue(self.result_for(self.r)['blocked'])
    def test_duplicate(self):
        self.assertIsNone(self.result_for(self.r,self.r)['companies'][0]['share'])
    def test_wrong_year(self):
        a=self.result_for((2024,*self.r[1:]))
        self.assertIsNone(a['tax'])
        self.assertFalse(a['companies'][0]['account'])
if __name__=='__main__':
    unittest.main()
