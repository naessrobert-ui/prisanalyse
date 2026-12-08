"""Local browser regression: a participant whose first microphone request fails can retry from the mic button.

Run against tests/preview_meet_plans.py, e.g.
    PYTHONPATH=. uvicorn tests.preview_meet_plans:app --port 8774
    python tests/browser_meet_mic_retry.py
"""
import os
import shutil
from playwright.sync_api import sync_playwright, expect

expect.set_options(timeout=25000)
base = os.environ.get('MEET_PLANS_TEST_URL', 'http://localhost:8774/')
chrome = os.environ.get('CHROME_PATH') or shutil.which('chromium') or shutil.which('google-chrome') or '/usr/bin/chromium'

# First getUserMedia call fails as if the user dismissed/denied the prompt; later calls work.
DENY_FIRST = '''window.testMicCalls=0;
const original=navigator.mediaDevices.getUserMedia.bind(navigator.mediaDevices);
navigator.mediaDevices.getUserMedia=(c)=>{if(c&&c.audio){window.testMicCalls++;
  if(window.testMicCalls===1)return Promise.reject(new DOMException('denied','NotAllowedError'));}
  return original(c);};'''
# In-app browsers often have no navigator.mediaDevices at all.
NO_MEDIA = "Object.defineProperty(navigator,'mediaDevices',{value:undefined});"

with sync_playwright() as p:
    browser = p.chromium.launch(executable_path=chrome, headless=True,
                                args=['--no-sandbox', '--use-fake-ui-for-media-stream', '--use-fake-device-for-media-stream'])
    errors = []

    host_ctx = browser.new_context(permissions=['microphone'])
    host_ctx.add_init_script(DENY_FIRST)
    a = host_ctx.new_page()
    a.on('pageerror', lambda e: errors.append(str(e)))
    a.goto(base)
    a.locator('#createMode').click()
    a.locator('#nameIn').fill('Vert')
    expect(a.locator('#joinBtn')).to_be_enabled(timeout=60000)
    a.locator('#joinBtn').click()
    expect(a.locator('#app')).to_be_visible()
    expect(a.locator('#notice')).to_contain_text('du er med som lytter')
    expect(a.locator('#notice')).to_contain_text('Slik fikser du det')
    expect(a.locator('#notice')).to_contain_text('mikrofonknappen')
    mic = a.locator('#micBtn')
    expect(mic).to_be_enabled()
    mic.click()
    expect(a.locator('#notice')).to_be_hidden()
    expect(mic).not_to_have_class('btn off')
    assert a.evaluate('window.testMicCalls') == 2
    # Clicking again now toggles mute as before, without a new permission request.
    mic.click()
    expect(mic).to_have_class('btn off')
    assert a.evaluate('window.testMicCalls') == 2

    # Real scenario: host already in the meeting, guest's first prompt fails, guest retries.
    a.locator('#micBtn').click()  # unmute host again
    room = a.evaluate('location.hash.slice(1)')
    guest_ctx = browser.new_context(permissions=['microphone'])
    guest_ctx.add_init_script(DENY_FIRST)
    g = guest_ctx.new_page()
    g.on('pageerror', lambda e: errors.append(str(e)))
    g.goto(base + '#' + room)
    g.locator('#nameIn').fill('Gjest')
    expect(g.locator('#joinBtn')).to_be_enabled(timeout=60000)
    g.locator('#joinBtn').click()
    expect(g.locator('#notice')).to_contain_text('Mikrofonen er blokkert')
    a.wait_for_function("document.querySelectorAll('audio').length>=1", timeout=30000)
    g.locator('#micBtn').click()
    expect(g.locator('#notice')).to_be_hidden()
    # The host must now receive live audio from the guest over the existing connection.
    a.wait_for_function('''async()=>{for(const el of document.querySelectorAll('audio')){
        const t=el.srcObject&&el.srcObject.getAudioTracks()[0]; if(t&&!t.muted&&t.readyState==='live')return true;}
        return false;}''', timeout=30000)

    app_ctx = browser.new_context()
    app_ctx.add_init_script(NO_MEDIA)
    b = app_ctx.new_page()
    b.on('pageerror', lambda e: errors.append(str(e)))
    b.goto(base)
    b.locator('#createMode').click()
    b.locator('#nameIn').fill('Inne i app')
    expect(b.locator('#joinBtn')).to_be_enabled(timeout=60000)
    b.locator('#joinBtn').click()
    expect(b.locator('#app')).to_be_visible()
    expect(b.locator('#notice')).to_contain_text('gir ikke nettsider tilgang til mikrofonen')

    # iPhone + Chrome (as in the real report): steps must point to Chrome and the iPhone settings.
    IOS_CHROME = ('Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 '
                  '(KHTML, like Gecko) CriOS/131.0 Mobile/15E148 Safari/604.1')
    ios_ctx = browser.new_context(user_agent=IOS_CHROME, permissions=['microphone'])
    ios_ctx.add_init_script(DENY_FIRST)
    i = ios_ctx.new_page()
    i.on('pageerror', lambda e: errors.append(str(e)))
    i.goto(base)
    i.locator('#createMode').click()
    i.locator('#nameIn').fill('iPhone')
    expect(i.locator('#joinBtn')).to_be_enabled(timeout=60000)
    i.locator('#joinBtn').click()
    expect(i.locator('#notice')).to_contain_text('Apper → Chrome')
    expect(i.locator('#notice')).to_contain_text('iPhone')
    assert 'Windows' not in i.locator('#notice').inner_text()

    # Microphone busy in another program.
    busy_ctx = browser.new_context(permissions=['microphone'])
    busy_ctx.add_init_script(DENY_FIRST.replace("'NotAllowedError'", "'NotReadableError'"))
    k = busy_ctx.new_page()
    k.on('pageerror', lambda e: errors.append(str(e)))
    k.goto(base)
    k.locator('#createMode').click()
    k.locator('#nameIn').fill('Opptatt')
    expect(k.locator('#joinBtn')).to_be_enabled(timeout=60000)
    k.locator('#joinBtn').click()
    expect(k.locator('#notice')).to_contain_text('opptatt')
    expect(k.locator('#notice')).to_contain_text('Teams')

    assert not errors, errors
    browser.close()
print('PASS: microphone retry after denied prompt, guest audio reaches host after retry, mute toggle unchanged, clear in-app browser message, device-specific help (iPhone/Chrome, busy mic).')
