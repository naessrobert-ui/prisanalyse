import sqlite3
import unittest
from historikk_v2 import build,read

def row(org,year,rev,profit,eq,kind='SELSKAP',start='01-01'):
    return [org,'Øst & Vest '+org,'4601','47.01',kind,str(year)+'-'+start,str(year)+'-12-31',rev,profit,eq,'100','2026-12-18']

class Test(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        rows=[row('1',2024,'100','20','50'),row('1',2025,'80','8','40'),
              row('2',2024,'200','0','20'),row('2',2025,'250','',''),
              row('3',2024,'0','0','0'),row('3',2025,'200','10','1'),
              row('4',2024,'90','1','1'),row('4',2025,'80','1','1','KONSERN'),
              row('5',2024,'50','4','4'),row('5',2025,'50','4','4',start='03-01'),
              row('6',2024,'50','1','5'),row('6',2025,'40','1','1'),row('6',2025,'30','2','1')]
        build(self.db,rows)
    def test_aggregate(self):
        x=read(self.db,{})
        self.assertEqual(x['summary']['n'],2)
        self.assertAlmostEqual(x['summary']['growth'],10)
        self.assertAlmostEqual(x['summary']['margin'],10)
        self.assertEqual(x['summary']['covered'],1)
        self.assertEqual(x['meta']['skipped'],2)
        self.assertIsNone(x['rows'][0]['delta'])
    def test_filters(self):
        x=read(self.db,dict(q='øst',weak='1',municipality='46',industry='47',delta='-10,0'))
        self.assertEqual(len(x['rows']),1)
        self.assertEqual([x['rows'][0][k] for k in ('growth','delta','equity_delta')],[-20,-10,-10])
        self.assertEqual(read(self.db,dict(q="' OR 1=1"))['summary']['n'],0)
        with self.assertRaises(ValueError):
            read(self.db,dict(growth='NaN'))
    def test_html(self):
        from jinja2 import Environment,FileSystemLoader
        from types import SimpleNamespace
        import html
        from pathlib import Path
        t=Environment(loader=FileSystemLoader(Path(__file__).parent/'templates'),autoescape=True).get_template('historikk_v2.html')
        s=t.render(request=SimpleNamespace(args={}),fmt=lambda x,d=1:'–' if x is None else str(round(x,d)),**read(self.db,{}))
        self.assertIn(html.escape('Øst & Vest 1'),s)
        self.assertIn('regnskap/selskap/1',s)

if __name__=='__main__':
    unittest.main()
