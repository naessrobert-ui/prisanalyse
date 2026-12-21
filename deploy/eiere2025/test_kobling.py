"""Syntetiske, toveis koblingstester. Ingen persondata."""
from kobling import match
areas={'5019':'4601','5003':'4601','0150':'0301'}
def tax(n='test nord',**changes):
    return dict(dict(n=n,ident='1970',post=None,municipality='4601',valid_old=True,valid_geo=True),**changes)
def person(n='test per nord',id=1,**changes):
    return dict(dict(n=n,id=id,place='5019 BERGEN',country='NO',ident='1970',locations=1),**changes)
def run(t,p):
    return match(t,p,areas)[0]
def test_match():
    t,p=tax(),person()
    assert run([t],[p])[0][-1].endswith('kommune')
    assert run([tax(post='5019',municipality=None)],[p])[0][-1].endswith('postnummer')
    assert run([tax('test per nord')],[person('test nord')])[0][-1].startswith('Mulig')
    assert run([tax('test per nord')],[person('test hans per nord')])
    for row in [tax(post='5003'),tax(post='5019',municipality='0301'),tax(municipality=None),
                tax(valid_old=False),tax(valid_geo=False),tax('test hans nord'),tax(ident='1971'),
                tax('test per sør'),tax('annen nord'),tax('nord test')]:
        assert not run([row],[p]),row
    for row in [person(country='SE'),person(place=''),person(place='50190 X'),person(locations=2),
                person(place='0150 OSLO'),person(place='9999 X')]:
        assert not run([t],[row])
    assert not run([t],[p,person('test hans nord',2)])
    assert not run([tax('test per nord'),tax('test hans nord')],[person('test nord')])
    assert not run([t],[p,person('test nord',2,place='0150 OSLO')])
    assert not run([tax('test per nord')],[person(place='0150 OSLO')])
    assert run([t],[p,person('test nord',2)])==[(2,'test nord','1970','Navn, år og kommune')]
    assert run([t,tax('test per nord')],[p])==[(1,'test per nord','1970','Navn, år og kommune')]
    assert run([tax('test per nord',municipality=None)],[p])[0][-1]=='Navn og år'
    assert run([tax(post='5019')],[p,person('test hans nord',2,place='5003 BERGEN')])[0][0]==1

def test_levels():
    def check(t,p):
        more=[]
        assert match(t,p,areas,more)==match(t,p,areas)
        return [(x[0],x[-1]) for x in more]
    a=person(place='0150 OSLO')
    assert check([tax(a['n'])],[a])==[(1,1)]
    assert check([tax()],[a])==[(1,2)]
    assert check([tax(post='5003')],[person('test nord')])==[(1,1)]
    assert not check([tax()],[person()])
    assert not check([tax()],[a,person('test jon nord',2,place='0150 OSLO')])
    assert not check([tax(),tax(a['n'],valid_old=False)],[a])
    assert not check([tax('test kari nord')],[a])
    assert not check([tax()],[person(locations=2,place='0150 OSLO')])
    assert not check([tax()],[person(country='SE')])
    assert not check([tax('test kari nord'),tax('test jon nord')],[person('test nord',place='0150 OSLO')])
    assert not check([tax(ident='1960')],[a])
    assert not check([tax(valid_geo=False)],[a])

if __name__=='__main__':
    test_levels()
    test_match()
    print('OK: navn, år, geografi, kildekonflikter og toveis entydighet')
