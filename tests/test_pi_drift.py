import base64
import json
import os
from pathlib import Path
from subprocess import CompletedProcess
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from deploy.pi import pi_drift as d


class Drift(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.state = self.root / 'local'
        self.state.mkdir()
        self.now = int(time.time()) - 1
        self.cfg = dict(repo="naessrobert-ui/example", repo_id=1, owner=236182628, issue=7,
                        issue_id=88, deploy=False, installed=self.now - 1000)
        self.mock('STATE', self.state)
        self.mock('UNITS', self.root / 'units')
        self.mock('HOME', self.root)
        d.write('config.json', self.cfg)
        d.write('cursor.json', {'id': 0})
        d.save(self.state / 'token', b'test-secret')
        self.calls = []
        self.comments = []
        self.private = True
        self.open = True
        self.net_error = False
        self.mock('api', self.api)
        self.good = dict(innlogging=True, http=302)
        self.mock('health', lambda: self.good)
        self.mock('prop', lambda u, p: str(self.root) if p == "WorkingDirectory" else
                  "loaded" if p == 'LoadState' else 'inactive' if u == d.TV else 'active')
        self.script = self.root / d.SCRIPT
        self.page = self.root / d.PAGE
        self.page.parent.mkdir(parents=True)
        self.script.parent.mkdir()
        self.old = b'# gammel kode'
        self.script.write_bytes(self.old)
        self.page.write_bytes(b'gammel side')
        self.code = b'print("ingen side")'

    def mock(self, name, replacement):
        obj = patch.object(d, name, replacement)
        obj.start()
        self.addCleanup(obj.stop)

    def comment(self, body='pi status', n=4, age=0, author=236182628):
        when = d.stamp(self.now - age)
        return dict(body=body, id=n, created_at=when, updated_at=when, user=dict(id=author, type='User'))

    def api(self, path, token=None, body=None):
        if path == '/user':
            return dict(id=self.cfg['owner'])
        if path == '/repos/' + self.cfg['repo']:
            return dict(private=self.private, id=1, full_name=self.cfg['repo'],
                        owner=dict(id=self.cfg['owner']), has_issues=True)
        if path.endswith('/issues/7'):
            return dict(id=88, state='open' if self.open else 'closed', user=dict(id=self.cfg['owner']))
        if path.endswith('/issues'):
            return dict(id=88, number=7)
        if '/comments?' in path:
            return self.comments
        if path.endswith('/comments'):
            if self.net_error:
                raise TimeoutError
            self.calls.append(body['body'])
            return {}
        if path == f'/repos/{d.SOURCE}/contents/{d.SCRIPT}?ref=main':
            self.assertIsNone(token)
            return dict(type='file', encoding='base64', content=base64.b64encode(self.code).decode())
        self.fail(path)

    def test_only_recent_unedited_owner(self):
        edited = self.comment()
        edited['updated_at'] = d.stamp(self.now + 1)
        for item in [self.comment(author=44), edited, self.comment(age=601), self.comment(age=-10),
                     self.comment(body='pi status\npi stopp tv'), self.comment(n=0),
                     self.comment(body='Pi-drift klar')]:
            self.assertFalse(d.eligible(item, self.cfg, 0, self.now))
        self.assertTrue(d.eligible(self.comment(), self.cfg, 0, self.now))

    def test_closed_and_public(self):
        self.comments = [self.comment()]
        self.open = False
        d.poll()
        self.private = False
        with self.assertRaises(d.Stop):
            d.poll()
        self.assertFalse(self.calls)

    def test_no_shell_no_injection(self):
        with patch.object(d, 'ctl') as ctl:
            for text in ('pi start web', 'pi stopp web', 'pi start tv; id', 'pi logg /etc/passwd',
                         'pi publiser tv HEAD xxx', 'pi logg tv && cat', 'pi test tv ' + '0'*64):
                with self.assertRaises(d.Stop):
                    d.dispatch(text, False)
            ctl.assert_not_called()
            d.dispatch('pi start tv', False)
            ctl.assert_called_once_with('--no-block', 'start', d.TV)

    def test_at_most_once_even_when_post_fails(self):
        self.comments = [self.comment('pi stopp tv')]
        self.net_error = True
        with patch.object(d, 'ctl') as ctl:
            with self.assertRaises(TimeoutError):
                d.poll()
            self.net_error = False
            d.poll()
            d.poll()
            ctl.assert_called_once_with('--no-block', 'stop', d.TV)
        self.assertEqual(len(self.calls), 1)
        self.assertNotIn('test-secret', self.calls[0])

    def test_log_counts_only(self):
        result = CompletedProcess([], 0, b'Error: token=abc123\nTraceback\nNo space left\n')
        with patch.object(d.subprocess, 'run', return_value=result):
            data = d.dispatch('pi logg web', False)
        self.assertNotIn('abc123', json.dumps(data))
        self.assertEqual(data['feil'], 2)
        self.assertEqual(data['kapasitet'], 1)

    def test_incorrect_version_or_permission(self):
        for cmd in ['pi publiser tv ' + '0'*64 + ' ' + d.digest(self.code), 'pi test tv ' + '0'*64]:
            with self.assertRaises(d.Stop):
                d.dispatch(cmd, True)
        with self.assertRaises(d.Stop):
            d.dispatch('pi angre tv', False)
        self.assertEqual(self.old, self.script.read_bytes())

    def setup_tv(self):
        from scripts import tv_serier as tv
        self.code = Path(tv.__file__).read_bytes() + b'\n# test\n'
        with patch.object(tv, 'DB', self.page.parent / "serier.db"):
            for medium in ("tv", "movie"):
                db = tv.aapne(medium)
                db.execute("INSERT INTO serier(id,navn,premiere) VALUES(7,?,date('now'))", (medium,))
                db.execute("INSERT INTO tilbud(id,tjeneste) VALUES(7,'NRK')")
                db.commit()
                db.close()
        return 'pi publiser tv ' + d.digest(self.old) + ' ' + d.digest(self.code)

    def test_publish_real_tv_and_restore(self):
        if b'data-medium="movie"' not in Path(d.SCRIPT).read_bytes():
            self.skipTest("Krever TV-versjon med filmer")
        cmd = self.setup_tv()
        backup = (self.page.parent / 'filmer.db').read_bytes()
        d.dispatch(cmd, True)
        self.assertEqual(self.script.read_bytes(), self.code)
        d.check_page(self.page.read_bytes())
        d.dispatch('pi angre tv', True)
        self.assertEqual(self.old, self.script.read_bytes())
        self.assertEqual(b'gammel side', self.page.read_bytes())
        self.assertEqual(backup, (self.page.parent / 'filmer.db').read_bytes())

    def test_automatic_rollback(self):
        self.mock('stage', lambda root, wanted: (self.code, b'test'))
        with patch.object(d, 'health', side_effect=[self.good, self.good, {'innlogging':False}]):
            with self.assertRaisesRegex(d.Stop, "gjenopprettet"):
                d.deploy(self.root, d.digest(self.old), d.digest(self.code))
        self.assertEqual(self.old, self.script.read_bytes())
        self.assertEqual(b'gammel side', self.page.read_bytes())
        self.assertFalse((self.state / 'pending.json').exists())

    def test_wrong_html_rejected(self):
        with self.assertRaises(d.Stop):
            d.check_page(b"<html>login</html>")

    def test_reopen_drops_waiting_commands(self):
        self.comments = [self.comment('pi stopp tv')]
        self.open = False
        d.poll()
        self.open = True
        with patch.object(d, 'ctl') as ctl:
            d.poll()
            d.poll()
            ctl.assert_not_called()

    def test_manual_changes_prevent_rollback(self):
        self.mock('stage', lambda root, wanted: (self.code, b'test'))
        d.deploy(self.root, d.digest(self.old), d.digest(self.code))
        self.script.write_bytes(b'# lokale endringer')
        with self.assertRaises(d.Stop):
            d.dispatch('pi angre tv', True)
        self.assertEqual(self.script.read_bytes(), b'# lokale endringer')
        self.assertFalse((self.state / 'pending.json').exists())

    def test_fixed_baseline(self):
        self.setup_tv()
        code = Path(d.SCRIPT).read_bytes()
        if d.digest(code) != d.FILM_SHA:
            self.skipTest("Krever fast filmversjon")
        obj = dict(type="file", encoding="base64", content=base64.b64encode(code).decode())
        with patch.object(d, "api", return_value=obj) as api:
            d.dispatch("pi test tv " + d.FILM_SHA, True)
            api.assert_called_once_with(f"/repos/{d.SOURCE}/contents/{d.SCRIPT}?ref={d.FILM_REF}")

    def test_install_token_is_private(self):
        (self.state / 'config.json').unlink()
        with patch.object(d.sys.stdin, 'isatty', return_value=True), patch.object(
             d.getpass, 'getpass', return_value="github_pat_example"), patch.object(d, 'ctl'):
            d.install(self.cfg["repo"], True)
        self.assertEqual(os.stat(self.state / 'token').st_mode & 0o777, 0o600)
        self.assertNotIn('github_pat', (d.UNITS / 'pi-drift.service').read_text())
        self.assertNotIn('github_pat', self.calls[0])
        self.assertTrue(d.read('config.json')['deploy'])


if __name__ == '__main__':
    unittest.main()
