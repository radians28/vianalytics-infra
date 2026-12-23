"""Harness shared by the UAT scripts: stack access, browser helpers and result recording."""
import json
import re
import subprocess
import time
import traceback
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

ROOT = Path(__file__).resolve().parent
REPO = ROOT.parent
DEMO = REPO / 'analysis' / 'user_guide' / 'demo_files'
REAL = REPO / 'UAT Data'
NEG = ROOT / 'test_data' / 'negative'
RESULTS = ROOT / 'results'
SHOTS = RESULTS / 'screenshots'
COMPOSE = ['docker', 'compose', '-f', str(ROOT / 'docker-compose.uat.yml')]
BASE = 'https://uat.localhost:8443'
ENV = dict(line.split('=', 1) for line in (ROOT / '.env').read_text().splitlines() if '=' in line)
ADMIN = (ENV['SEED_ADMIN_EMAIL'], ENV['SEED_ADMIN_PASSWORD'])
MEMBER_PASSWORD = 'Royal#2026'

expect.set_options(timeout=15_000)


class Blocked(Exception):
    pass


class NotApplicable(Exception):
    pass


def _load(name):
    path = RESULTS / name
    return json.loads(path.read_text()) if path.exists() else {}


RESULTS.mkdir(exist_ok=True)
SHOTS.mkdir(exist_ok=True)
results = _load('results.json')
state = _load('state.json')     # accounts, upload ids, chosen SKUs: shared between runs


def save():
    (RESULTS / 'results.json').write_text(json.dumps(results, indent=1))
    (RESULTS / 'state.json').write_text(json.dumps(state, indent=1))


def sql(query: str) -> list[list[str]]:
    out = subprocess.run(
        [*COMPOSE, 'exec', '-T', 'db', 'psql', '-U', ENV['POSTGRES_USER'], '-d', ENV['POSTGRES_DB'],
         '-v', 'ON_ERROR_STOP=1', '-At', '-F', '\x1f', '-c', query],
        capture_output=True, text=True, check=True).stdout
    return [line.split('\x1f') for line in out.splitlines() if line]


def scalar(query: str):
    rows = sql(query)
    return rows[0][0] if rows else None


def lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


# ------------------------------------------------------------------ browser

class Browser:
    def __enter__(self):
        self.pw = sync_playwright().start()
        self.browser = self.pw.chromium.launch()
        self.sessions = {}
        return self

    def __exit__(self, *exc):
        self.browser.close()
        self.pw.stop()

    def new_page(self):
        context = self.browser.new_context(ignore_https_errors=True, viewport={'width': 1600, 'height': 1000},
                                           timezone_id='Asia/Jakarta', base_url=BASE)
        context.grant_permissions(['clipboard-read', 'clipboard-write'], origin=BASE)
        page = context.new_page()
        page.set_default_timeout(15_000)
        return page

    def session(self, key='admin', creds=ADMIN):
        """A signed-in page, kept for the whole run."""
        page = self.sessions.get(key)
        if page is None:
            page = self.sessions[key] = self.new_page()
            login(page, *creds)
            expect(page).to_have_url(re.compile('/upload'))
        return page

    def drop(self, key):
        page = self.sessions.pop(key, None)
        if page:
            page.context.close()


def login(page, email, password):
    page.goto('/login')
    page.fill('#email', email)
    page.fill('#password', password)
    page.click('button.login-submit')


def goto(page, path):
    page.goto(path)
    page.wait_for_load_state('networkidle')


def token(page):
    return page.evaluate("JSON.parse(localStorage.getItem('access_token') || '{}').access_token || ''")


def api(page, method, path, body=None):
    """(status, json or text) of an API call with the page's session."""
    headers = {'Authorization': f'Bearer {token(page)}'} if page.url.startswith(BASE) else {}
    res = page.request.fetch(f'{BASE}/api{path}', method=method, headers=headers, data=body)
    try:
        return res.status, res.json()
    except Exception:
        return res.status, res.text()


def texts(locator) -> str:
    return ' | '.join(' '.join(t.split()) for t in locator.all_inner_texts() if t.strip())


def toast(page) -> str:
    """Text of the antd message(s) on screen."""
    msg = page.locator('.ant-message-notice')
    msg.first.wait_for()
    return texts(msg)


def clear_toasts(page):
    page.evaluate("document.querySelectorAll('.ant-message-notice').forEach(e => e.remove())")


def rows(scope):
    return scope.locator('.ant-table-tbody > tr.ant-table-row')


def filter_column(page, header: str, label: str, value: str, scope=None):
    """Type into the search dropdown of a table column."""
    th = (scope or page).locator('th', has_text=header).first
    th.locator('.ant-table-filter-trigger').click()
    box = page.get_by_placeholder(f'Search {label}', exact=True).last
    box.fill(value)
    box.press('Enter')
    page.wait_for_load_state('networkidle')
    page.wait_for_timeout(500)


def pick_menu(page, item: str):
    page.locator('.ant-dropdown:not(.ant-dropdown-hidden) .ant-dropdown-menu-item', has_text=item).click()


def confirm_popup(page, button: str):
    pop = page.locator('.ant-popover:not(.ant-popover-hidden) .ant-popconfirm, .ant-popconfirm:visible').last
    pop.get_by_role('button', name=button).click()


# ------------------------------------------------------------------ uploads

def choose_marketplace(page, name):
    page.locator('button.mkt-button', has_text=name).click()


def queue_files(page, marketplace, files) -> list[str]:
    """Queue order files through the UI; returns their upload ids in file order."""
    goto(page, '/upload')
    choose_marketplace(page, marketplace)
    since = scalar('select now()')
    page.locator('input[type=file]').set_input_files([str(f) for f in files])
    n = len(files)
    page.get_by_role('button', name=f'Queue {n} file').click()
    deadline = time.time() + 180
    while True:
        found = sql(f"select upload_id from public.upload_progress where created_at >= {lit(since)}::timestamptz "
                    "- interval '1 second' and coalesce(meta_data->>'upload_type','order')='order' "
                    'order by queued_at')
        if len(found) >= n:
            return [r[0] for r in found[-n:]]
        if time.time() > deadline:
            raise AssertionError(f'only {len(found)} of {n} file(s) appeared in the pipeline: {toast(page)}')
        time.sleep(2)


def upload_info(upload_id):
    r = sql('select status, coalesce(total_rows::text,\'\'), coalesce(processed_rows::text,\'\'), '
            "coalesce(error_message,''), coalesce(meta_data->>'sku_review_pending',''), file_name "
            f'from public.upload_progress where upload_id = {lit(upload_id)}')[0]
    return dict(zip(('status', 'total', 'processed', 'error', 'pending', 'file'), r))


def wait_upload(upload_id, timeout=3600, done=('Completed', 'Failed', 'Paused')):
    start = time.time()
    while True:
        info = upload_info(upload_id)
        if info['status'] in done:
            info['seconds'] = int(time.time() - start)
            return info
        if time.time() - start > timeout:
            raise AssertionError(f"upload still {info['status']} after {timeout}s ({info['file']})")
        time.sleep(5)


def pipeline_row(page, file_name, status=None):
    """The newest pipeline row of a file, found with the Job File search."""
    goto(page, '/upload')
    filter_column(page, 'Job File', 'file name', file_name, scope=page.locator('.pipeline-card'))
    found = rows(page.locator('.pipeline-card'))
    if status:
        found = found.filter(has_text=status)
    found.first.wait_for()
    return found.first


# ------------------------------------------------------------------ results

def run_case(browser, case_id: str, fn, close=True):
    """fn(browser) returns the actual result text; AssertionError = Fail, Blocked, NotApplicable.
    Anything else is a script or environment error ('Error') to be looked at, not an app verdict."""
    started = time.time()
    remarks = ''
    try:
        out = fn(browser)
        actual, remarks = out if isinstance(out, tuple) else (out, '')
        status = 'Pass'
    except Blocked as e:
        status, actual, remarks = 'Blocked', 'Not executed.', str(e)
    except NotApplicable as e:
        status, actual, remarks = 'N/A', 'Not executed.', str(e)
    except AssertionError as e:
        status, actual = 'Fail', str(e).split('\nCall log:')[0].strip()
    except Exception as e:
        status, actual = 'Error', f'{type(e).__name__}: {str(e)[:600]}'
        traceback.print_exc()
    for key, page in list(browser.sessions.items()):
        try:
            page.screenshot(path=str(SHOTS / f'{case_id}_{key}.png'))
            if close:
                page.keyboard.press('Escape')
            clear_toasts(page)
        except Exception:
            pass
    results[case_id] = {'status': status, 'actual': actual, 'remarks': remarks,
                        'seconds': int(time.time() - started)}
    save()
    print(f'{case_id:10} {status:8} {int(time.time() - started):>5}s  {actual[:220]}', flush=True)
