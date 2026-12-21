from skattesum import enrich25

def test_sum():
    base=dict(navn='Test Eier',fodselsaar=1960,aar=2025,inntekt=200,formue=300)
    owner=dict(n='test eier',ident='1960',place='5019 BERGEN',n_profit=2,posts=2,
               wage=100,profit=500,wageplus=600,taxmatch='Navn og år',income=200,wealth=300)
    def result(changes=None,values=None,multi=False,occupation=True):
        person={**base,**(changes or {})}
        def query(sql,args):
            assert args==(['test eier'],['test eier'])
            return [{**owner,**(values or {})}]*(2 if multi else 1)
        enrich25([person],query,occupation=occupation)
        return person.get('sum25')
    assert result()==600
    alias=dict(n='test annen eier',tax_name='test eier',taxmatch='Mulig treff: fornavn, etternavn, år og kommune')
    assert result(values=alias,occupation=False)==600
    assert result(values=alias)==600
    assert result(values=dict(taxmatch=None),occupation=False) is None
    for values in [dict(avvik=True),dict(fodselsaar=None),dict(postnummer='0123'),dict(inntekt=400)]:
        assert result(values) is None
    for values in [dict(n_profit=1),dict(taxmatch=None),dict(wage=None),dict(profit=None)]:
        assert result(values=values) is None
    assert result(multi=True) is None
    assert result(dict(aar=2024),occupation=False) is None
    assert result(dict(aar=2024,inntekt=999))==600
    assert result(values=dict(wage=0,wageplus=500))==500
    assert result(values=dict(profit=-200,wageplus=-100))==-100

if __name__=='__main__':
    test_sum()
    print('OK: lønn og årsresultat 2025')
