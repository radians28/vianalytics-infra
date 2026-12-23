"""The 82 cases of 'UAT Data/UAT Script.xlsx' against the UAT stack.

    uat/.venv/bin/python uat/uat_run.py               # every group, in dependency order
    uat/.venv/bin/python uat/uat_run.py team auth     # only these groups

Results go to uat/results/results.json (one screenshot per case); report.py writes them into a copy
of the UAT workbook.
"""
import re
import sys
import time

import openpyxl
from playwright.sync_api import expect

from uat_lib import (ADMIN, BASE, DEMO, MEMBER_PASSWORD, REAL, ROOT, Blocked, Browser, api,
                     choose_marketplace, clear_toasts, confirm_popup, filter_column, goto, lit, login,
                     pick_menu, pipeline_row, queue_files, rows, run_case, scalar, sql, state, texts,
                     toast, token, upload_info, wait_upload)

DATA = ROOT / 'test_data'
SHOPEE_JUL = DEMO / 'Order.all.20260701_20260731_part_5_of_5.xlsx'
SHOPEE_NEW = DEMO / 'Order.all.20260801_DEMO_new_listings.xlsx'
BLIBLI_SEP = DEMO / 'blibli_order_202609.xlsx'
ORDERS = REAL / 'orders'
TRAFFIC = REAL / 'traffics'
M1, A1 = 'uat.member1@example.com', 'uat.admin1@example.com'


def password_of(email):
    return state.get('passwords', {}).get(email, MEMBER_PASSWORD)


def member(b):
    return b.session('member', (M1, password_of(M1)))


def sidebar(page):
    return texts(page.locator('.sidebar-container'))


# ================================================================ sign-in & account

def auth01(b):
    page = b.new_page()
    page.goto('/')
    expect(page.locator('.login-title'), 'no Welcome back page').to_have_text('Welcome back')
    login(page, *ADMIN)
    b.sessions['admin'] = page
    expect(page, 'not on Upload Order').to_have_url(re.compile('/upload$'))
    expect(page.locator('.header-title')).to_have_text('Upload Order')
    menu = sidebar(page)
    assert 'Team Members' in menu, f'no Team Members in the sidebar: {menu}'
    header = texts(page.locator('.header-right'))
    assert 'System Ready' in header and 'Admin' in header, f'header shows {header}'
    return f'Welcome back shown, then Upload Order. Sidebar: {menu}. Header: {header}.'


def auth02(b):
    page = b.new_page()
    goto(page, '/login')
    with page.expect_response('**/api/user/login') as res:
        login(page, ADMIN[0], 'Wrong#Pass1')
    status = res.value.status
    page.wait_for_timeout(2000)
    error = texts(page.locator('.login-error, .ant-message-notice'))
    assert status == 401 and page.locator('.ant-message-notice', has_text='Invalid email or password').count(), (
        f'HTTP {status}, no toast: {error}')
    button = texts(page.locator('button.login-submit'))
    page.screenshot(path=str(ROOT / 'results' / 'screenshots' / 'AUTH-02_login.png'))
    stayed = '/login' in page.url
    menu = page.locator('.sidebar-container').count()
    page.context.close()
    assert stayed and not menu, 'the wrong password was not refused'
    assert error, (f'Sign-in refused (HTTP {status}) but no error message is shown; '
                   f'the button reads "{button}".')
    return f'Refused (HTTP {status}) with "{error}"; stays on the sign-in page, no menu.'


def auth03(b):
    page = member(b)
    goto(page, '/upload')
    menu = sidebar(page)
    for item in ('Upload', 'SKU Master', 'SKU Bundling'):
        assert item in menu, f'{item} missing: {menu}'
    assert 'Team Members' not in menu, f'Team Members shown to a Member: {menu}'
    return f'Member lands on Upload Order. Sidebar: {menu}.'


def auth04(b):
    page = b.session()
    goto(page, '/upload')
    page.locator('.user-profile').click()
    menu = texts(page.locator('.ant-dropdown-menu-item'))
    assert 'Settings' in menu and 'Logout' in menu, f'menu shows {menu}'
    return f'Menu opens with {menu}.'


def open_settings(page):
    goto(page, '/upload')
    page.locator('.user-profile').click()
    pick_menu(page, 'Settings')
    drawer = page.locator('.ant-drawer-section')
    drawer.get_by_text('Change Password').first.wait_for()
    return drawer


def auth05(b):
    page = member(b)
    drawer = open_settings(page)
    inputs = drawer.locator('form').first.locator('input:not([disabled])')
    inputs.nth(0).fill('Renamed')
    inputs.nth(1).fill('Tester')
    drawer.get_by_role('button', name='Save Changes').click()
    message = toast(page)
    expect(page.locator('.user-role')).to_have_text('Renamed Tester')
    page.reload()
    expect(page.locator('.user-role'), 'old name after refresh').to_have_text('Renamed Tester')
    return f'"{message}"; top bar shows Renamed Tester, also after refresh.'


def auth06(b):
    drawer = open_settings(member(b))
    role = drawer.locator('input').first
    expect(role, 'role field is editable').to_be_disabled()
    return f'Role "{role.input_value()}" is shown in a disabled field.'


def change_password(drawer, current, new):
    inputs = drawer.locator('input[type=password]')
    for i, value in enumerate((current, new, new)):
        inputs.nth(i).fill(value)
    drawer.get_by_role('button', name='Change Password').click()


def auth07(b):
    page = member(b)
    old, new = password_of(M1), 'Royal#2027'
    change_password(open_settings(page), old, new)
    message = toast(page)
    assert 'changed' in message.lower(), message
    state.setdefault('passwords', {})[M1] = new
    b.drop('member')
    p = b.new_page()
    goto(p, '/login')
    login(p, M1, new)
    expect(p, 'new password does not work').to_have_url(re.compile('/upload'))
    status, _ = api(p, 'POST', '/user/login', {'user_email': M1, 'password': old})
    p.context.close()
    assert status != 200, 'the old password still works'
    return f'"{message}"; sign-in works with the new password, the old one is refused (HTTP {status}).'


def auth08(b):
    page = member(b)
    drawer = open_settings(page)
    seen, wrong = [], []
    for label, value in (('a', 'Royal2026'), ('b', 'Royal-2026'), ('c', 'royal#2026'), ('d', 'ROYAL#2026'),
                         ('e', 'Royal#Can'), ('f', 'Ro#1'), ('g', 'Royal#2026abcdefghijkl')):
        change_password(drawer, password_of(M1), value)
        alert = drawer.locator('.ant-alert-error')
        alert.first.wait_for()
        page.wait_for_timeout(200)
        seen.append(f'{label}) {value}: {texts(alert)}')
        status, _ = api(page, 'POST', '/user/change-password',
                        {'current_password': password_of(M1), 'new_password': value})
        if status == 200:
            wrong.append(label)
    assert not wrong, f'the API accepted password(s) {wrong}'
    return 'All refused, in the form and by the API. ' + '; '.join(seen)


def auth09(b):
    page = b.new_page()
    goto(page, '/login')
    login(page, M1, password_of(M1))
    expect(page).to_have_url(re.compile('/upload'))
    page.locator('.user-profile').click()
    pick_menu(page, 'Logout')
    expect(page).to_have_url(re.compile('/login'))
    page.go_back()
    page.wait_for_timeout(2000)
    back = page.url
    back_form = page.locator('.login-title').count()
    page.screenshot(path=str(ROOT / 'results' / 'screenshots' / 'AUTH-09_back.png'))
    page.goto('/upload')
    page.wait_for_load_state('networkidle')
    direct = page.url
    shell = page.locator('.app-shell').count()
    page.context.close()
    assert not shell and '/login' in direct, f'application page opens after logout: {direct}'
    assert back_form, (f'Logout shows the sign-in page and the address bar ({direct}) is protected, but browser '
                       f'Back shows a blank page at {back} instead of the sign-in page. No data is shown.')
    return f'Logout returns to sign-in; browser back and the address bar stay on {direct}.'


def auth10(b):
    page = b.session()
    page.set_viewport_size({'width': 1280, 'height': 900})
    goto(page, '/sku')
    card = page.locator('.sku-view .card')
    wide = card.bounding_box()['width']
    page.locator('.collapse-btn').click()
    page.wait_for_timeout(600)
    collapsed = card.bounding_box()['width']
    page.locator('.collapse-btn').click()
    page.wait_for_timeout(600)
    restored = card.bounding_box()['width']
    page.set_viewport_size({'width': 1600, 'height': 1000})
    assert collapsed > wide and abs(restored - wide) < 2, f'table width {wide}/{collapsed}/{restored}'
    return (f'Sidebar collapses (table {wide:.0f}px -> {collapsed:.0f}px) and is restored ({restored:.0f}px).',
            'Checked at 1280px wide. From about 1600px the table card is capped (1180px) and does not widen.')


# ================================================================ team

def team_page(b, email=None):
    page = b.session()
    goto(page, '/team')
    if email:
        filter_column(page, 'Email', 'email', email)
    return page


def member_row(b, email):
    page = team_page(b, email)
    row = rows(page).filter(has_text=email)
    row.first.wait_for()
    return page, row.first


def team01(b):
    page = team_page(b)
    rows(page).first.wait_for()
    head = texts(page.locator('.ant-table-thead'))
    body = texts(rows(page))
    assert 'Role' in head and 'Status' in head and ('Active' in body or 'Pending' in body), body
    return f'List shows columns {head}; rows: {body}.'


def add_member(b, email, first, last, role=None):
    page = team_page(b)
    page.get_by_role('button', name='Add Team Member').click()
    drawer = page.locator('.ant-drawer-section')
    drawer.get_by_placeholder('name@company.com').fill(email)
    inputs = drawer.locator('.ant-drawer-body input.ant-input')
    inputs.nth(1).fill(first)
    inputs.nth(2).fill(last)
    default = drawer.locator('.ant-radio-wrapper-checked').inner_text()
    if role:
        drawer.locator('.ant-radio-wrapper', has_text=role).click()
    drawer.get_by_role('button', name='Add', exact=True).click()
    return page, drawer, default


def team02(b):
    page, _, default = add_member(b, M1, 'Uat', 'Member')
    message = toast(page)
    _, row = member_row(b, M1)
    text = ' '.join(row.inner_text().split())
    assert default == 'Member', f'default role is {default}'
    assert 'Member' in text and 'Pending' in text, text
    assert 'OTP' in message, f'no one-time token in "{message}"'
    return f'Default role Member; listed as "{text}"; message "{message[:60]}...".'


def team03(b):
    add_member(b, A1, 'Uat', 'Admin', role='Admin')
    _, row = member_row(b, A1)
    text = ' '.join(row.inner_text().split())
    assert 'Admin' in text and 'Pending' in text, text
    return f'Listed as "{text}".'


def team04(b):
    before = scalar('select count(*) from public.team_member')
    seen = []
    for label, email in (('empty e-mail', ''), ('existing e-mail', M1)):
        page, drawer, _ = add_member(b, email, 'Dup', 'Member')
        alert = drawer.locator('.ant-alert-error')
        alert.wait_for()
        seen.append(f'{label}: "{texts(alert)}"')
        page.keyboard.press('Escape')
    after = scalar('select count(*) from public.team_member')
    assert before == after, f'member count changed {before} -> {after}'
    return 'Not added; ' + '; '.join(seen)


def verify_link(b, email):
    page, row = member_row(b, email)
    row.get_by_role('button', name='Row actions').click()
    pick_menu(page, 'Show Verification Link')
    modal = page.locator('.ant-modal-container').filter(has_text='Verification Link')
    modal.wait_for()
    shown = modal.locator('input').input_value()
    modal.get_by_role('button', name='Copy Link').click()
    message = toast(page)
    copied = page.evaluate('navigator.clipboard.readText()')
    return shown, copied, message


def team05(b):
    shown, copied, message = verify_link(b, M1)
    assert shown.startswith(f'{BASE}/verify?token=') and copied == shown, f'shown {shown}, copied {copied}'
    state['link_member1'] = shown
    return f'Dialog shows the link; Copy Link puts the same full link on the clipboard ("{message}").'


def team06(b):
    page = b.new_page()
    goto(page, '/login')
    with page.expect_response('**/api/user/login') as res:
        login(page, M1, MEMBER_PASSWORD)
    page.wait_for_timeout(1500)
    url, error = page.url, texts(page.locator('.login-error'))
    page.context.close()
    assert '/login' in url and res.value.status != 200, f'a Pending member signed in ({url})'
    return f'Refused (HTTP {res.value.status}); stays on sign-in. Message shown: "{error or "none"}".'


def set_password(page, value):
    page.fill('#password', value)
    page.fill('#confirmPassword', value)
    page.get_by_role('button', name='Set Password').click()


def team07(b):
    page = b.new_page()
    goto(page, state['link_member1'])
    expect(page.locator('.login-title')).to_have_text('Set your password')
    set_password(page, 'royal2026')
    error = texts(page.locator('.login-error'))
    page.context.close()
    saved = scalar(f'select verified_at is not null from public.team_member where user_email={lit(M1)}')
    assert error and saved == 'f', f'error "{error}", verified={saved}'
    return f'Set your password page says "{error}"; nothing saved.'


def team08(b):
    page = b.new_page()
    goto(page, state['link_member1'])
    set_password(page, MEMBER_PASSWORD)
    expect(page, 'not signed in after setting the password').to_have_url(re.compile('/upload'))
    state.setdefault('passwords', {})[M1] = MEMBER_PASSWORD
    b.sessions['member'] = page
    menu = sidebar(page)
    _, row = member_row(b, M1)
    text = ' '.join(row.inner_text().split())
    assert 'Team Members' not in menu and 'Active' in text, f'menu {menu}; row {text}'
    return f'Signed in straight away without Team Members; Admin list shows "{text}".'


def team09(b):
    page = b.new_page()
    goto(page, state['link_member1'])
    page.wait_for_timeout(1500)
    title = texts(page.locator('.login-title'))
    error = texts(page.locator('.login-error'))
    page.context.close()
    assert title == 'Invalid link', f'the used link still opens "{title}"'
    return f'"{title}": "{error}".'


def change_role(b, email, role):
    page, row = member_row(b, email)
    row.get_by_role('button', name='Row actions').click()
    pick_menu(page, 'Change Role')
    modal = page.locator('.ant-modal-container').filter(has_text='Select a new role')
    modal.locator('.ant-radio-wrapper', has_text=role).click()
    modal.get_by_role('button', name='Confirm').click()
    message = toast(page)
    _, row = member_row(b, email)
    expect(row).to_contain_text(role)
    b.drop('member')
    return message, sidebar(member(b))


def team10(b):
    message, menu = change_role(b, M1, 'Admin')
    assert 'Team Members' in menu, menu
    return f'"{message}"; list shows Admin; after signing in again the menu is {menu}.'


def team11(b):
    message, menu = change_role(b, M1, 'Member')
    assert 'Team Members' not in menu, menu
    return f'"{message}"; list shows Member; after signing in again the menu is {menu}.'


def team12(b):
    page, row = member_row(b, A1)
    row.get_by_role('button', name='Row actions').click()
    pick_menu(page, 'Delete')
    page.locator('.ant-modal-confirm').get_by_role('button', name='Cancel').click()
    _, row = member_row(b, A1)
    return f'After Cancel the member is still listed: "{" ".join(row.inner_text().split())}".'


def team13(b):
    # give the account a password first, so "cannot sign in" is caused by the delete
    shown, _, _ = verify_link(b, A1)
    p = b.new_page()
    goto(p, shown)
    set_password(p, MEMBER_PASSWORD)
    expect(p).to_have_url(re.compile('/upload'))
    p.context.close()
    page, row = member_row(b, A1)
    row.get_by_role('button', name='Row actions').click()
    pick_menu(page, 'Delete')
    page.locator('.ant-modal-confirm').get_by_role('button', name='Delete').click()
    message = toast(page)
    page = team_page(b, A1)
    page.wait_for_timeout(800)
    listed = rows(page).filter(has_text=A1).count()
    status, _ = api(page, 'POST', '/user/login', {'user_email': A1, 'password': MEMBER_PASSWORD})
    assert status != 200, 'the deleted user can still sign in'
    assert not listed, (f'"{message}" and sign-in is refused (HTTP {status}), but the user is still in the '
                        f'list: "{texts(rows(page))}".')
    return f'"{message}"; removed from the list; sign-in refused (HTTP {status}).'


def team14(b):
    page = member(b)
    goto(page, '/upload')
    assert 'Team Members' not in sidebar(page)
    goto(page, '/team')
    url = page.url
    assert '/team' not in url, f'a Member can open {url}'
    status, _ = api(page, 'POST', '/user', {})
    assert status == 403, f'the member list API answers {status} to a Member'
    return f'No menu entry; /team redirects to {url}; the member list API answers {status}.'


# ================================================================ order upload

def finish(upload_id, expected=('Completed',), timeout=3600):
    info = wait_upload(upload_id, timeout)
    detail = f"{info['file']}: {info['status']} after {info['seconds']}s, {info['processed'] or 0} rows"
    assert info['status'] in expected, f"{detail}. Error: {info['error'][:300]}"
    return info, detail


def row_text(page, info):
    return ' '.join(pipeline_row(page, info['file'], info['status']).inner_text().split())


def saved(download):
    DATA.mkdir(exist_ok=True)
    path = DATA / download.suggested_filename
    download.save_as(path)
    return path


def ord01(b):
    page = b.session()
    goto(page, '/upload')
    before = scalar('select count(*) from public.upload_progress')
    page.locator('input[type=file]').set_input_files(str(DEMO / 'notes.txt'))
    message = toast(page)
    assert 'unsupported file type (.xlsx, .xls, .csv only)' in message, message
    assert page.locator('.staged-file').count() == 0
    assert scalar('select count(*) from public.upload_progress') == before, 'something was queued'
    return f'Refused at once: "{message}". Nothing queued.'


def ord02(b):
    page = b.session()
    goto(page, '/upload')
    seen, wrong = [], []
    for name, expected in (('Shopee', 'order_shopee'), ('Tokopedia', 'order_tiktok_tokped'),
                           ('Lazada', 'order_lazada'), ('TikTok Shop', 'order_tiktok_tokped'),
                           ('Blibli', 'order_blibli')):
        choose_marketplace(page, name)
        active = texts(page.locator('.badge-active-mkt'))
        with page.expect_download() as download:
            page.locator('.dropzone-actions a').click()
        sheets = openpyxl.load_workbook(saved(download.value)).sheetnames
        got = download.value.suggested_filename
        seen.append(f'{name}: {active}, {got}')
        if expected not in got or name not in active or not sheets:
            wrong.append(name)
    assert not wrong, f'wrong sample for {wrong}: {seen}'
    return '; '.join(seen) + ' (all open as Excel).'


def ord03(b):
    page = b.session()
    ids = queue_files(page, 'Shopee', [SHOPEE_JUL])
    state['ord03'] = ids[0]
    row = row_text(page, upload_info(ids[0]))
    assert any(s in row for s in ('Queued', 'Processing', 'Done')), row
    return f'Listed in the pipeline: "{row}".'


def ord04(b):
    files = sorted((ORDERS / 'Shopee.202610').glob('*.xlsx'))[:2]
    page = b.session()
    goto(page, '/upload')
    choose_marketplace(page, 'Shopee')
    # a spare input holds the files, so the drop carries real ones
    page.evaluate("document.body.insertAdjacentHTML('beforeend','<input type=file multiple id=uat-drag>')")
    page.locator('#uat-drag').set_input_files([str(f) for f in files])
    handle = page.evaluate_handle("""() => {
        const dt = new DataTransfer()
        for (const f of document.querySelector('#uat-drag').files) dt.items.add(f)
        return dt
    }""")
    page.locator('.dropzone-card').dispatch_event('drop', {'dataTransfer': handle})
    listed = texts(page.locator('.staged-file-name'))
    assert all(f.name in listed for f in files), f'staged list: {listed}'
    since = scalar('select now()')
    page.get_by_role('button', name='Queue 2 files').click()
    page.wait_for_timeout(1000)
    deadline = time.time() + 180
    while len(found := sql(f"select upload_id, status from public.upload_progress where created_at >= "
                           f'{lit(since)} order by queued_at')) < 2:
        assert time.time() < deadline, f'only {len(found)} job(s) queued: {toast(page)}'
        time.sleep(2)
    state['ord04'] = [r[0] for r in found]
    return f'Both dropped files listed before queuing ({listed}); two jobs: {[r[1] for r in found]}.'


def ord05(b):
    page = b.session()
    parts = sorted((ORDERS / 'Shopee.202610').glob('*.xlsx'))[2:4]
    queue_files(page, 'Shopee', parts)
    for _ in range(30):
        goto(page, '/upload')
        head = texts(page.locator('.pipeline-card .ant-table-thead'))
        table = [' '.join(t.split()) for t in rows(page.locator('.pipeline-card')).all_inner_texts()]
        if any('Processing' in t for t in table):
            break
        time.sleep(2)
    active = [t for t in table if 'Processing' in t or 'Queued' in t]
    if not active:
        raise Blocked('All jobs had finished before the pipeline could be observed.')
    first_done = next((i for i, t in enumerate(table) if 'Completed' in t), len(table))
    assert all(table.index(t) < first_done for t in active), f'active jobs are not pinned on top: {table}'
    processing = [t for t in active if 'Processing' in t]
    assert all('#1 Now' in t and 'Auto-ingesting' in t for t in processing), processing
    wib = 'Columns: ' + head
    assert len(processing) == 1, f'{len(processing)} jobs are processed at the same time: {processing}'
    queued = [t for t in active if 'Queued' in t]
    assert queued and not any(t.startswith('#1 ') for t in queued), f'queued jobs behind it: {queued}'
    return f'Active jobs on top: {active}. {wib}', (
        'The pipeline table has no time column, so "Times are in WIB" cannot be checked there.')


def completes_once_known(b, marketplace, path, first_id):
    """The precondition "required SKUs exist" does not hold on a new database: the first run is Paused.
    The admin approves the review, then the same file must go through without one."""
    first = wait_upload(first_id, 1800)
    note = ''
    if first['status'] == 'Paused':
        resolved = resolve_all(b, [first_id])
        assert upload_info(first_id)['status'] == 'Completed', f'did not complete after approval: {resolved}'
        note = (f"Empty SKU master: the first run ended Paused with {first['pending']} listing(s) to review; "
                'after approval it ended Completed. The expected result is from the second upload of the file.')
        first_id = queue_files(b.session(), marketplace, [path])[0]
    info, detail = finish(first_id)
    row = row_text(b.session(), info)
    assert 'Completed' in row and ('SKU' in row), row
    return f'{detail}. Row: "{row}".', note


def ord06(b):
    out = completes_once_known(b, 'Shopee', SHOPEE_JUL, state['ord03'])
    resolve_all(b, state.get('ord04', []))
    return out


def ord07(b):
    if 'ord07' not in state:
        state['ord07'] = queue_files(b.session(), 'Blibli', [BLIBLI_SEP])[0]
    return completes_once_known(b, 'Blibli', BLIBLI_SEP, state['ord07'])


def upload_one(b, marketplace, path, expected=('Completed', 'Paused'), key=None):
    ids = queue_files(b.session(), marketplace, [path])
    if key:
        state[key] = ids[0]
    info, detail = finish(ids[0], expected)
    orders = scalar(f'select count(*) from royal_canin.t_order o join royal_canin.log_etl_run r on '
                    f"r.run_id=o.etl_run_id where r.upload_id={lit(ids[0])}")
    return info, f'{detail}, {orders} orders carry this upload'


def ord08(b):
    return upload_one(b, 'Lazada', ORDERS / 'Lazada-202610.xlsx', key='ord08')[1] + '.'


def ord09(b):
    return upload_one(b, 'TikTok Shop', ORDERS / 'Tiktok-202610-11.xlsx', key='ord09')[1] + '.'


def ord10(b):
    return upload_one(b, 'Tokopedia', ORDERS / 'Tokopedia-202610.xlsx', key='ord10')[1] + '.'


def ord11(b):
    if 'ord11' not in state or upload_info(state['ord11'])['status'] != 'Failed':
        state['ord11'] = queue_files(b.session(), 'Lazada', [BLIBLI_SEP])[0]
    info, detail = finish(state['ord11'], ('Failed',), 1500)
    loaded = scalar(f'select count(*) from royal_canin.t_order o join royal_canin.log_etl_run r on '
                    f"r.run_id=o.etl_run_id where r.upload_id={lit(state['ord11'])}")
    text = row_text(b.session(), info)
    assert loaded == '0', f'{loaded} orders were loaded from the wrong file'
    assert 'Processing failed' in text and 'Not a Lazada order export' in text, text
    return f'Status Failed after {info["seconds"]}s. Row: "{text}". No orders loaded.'


def ord12(b):
    if 'ord11' not in state:
        raise Blocked('ORD-11 did not produce a Failed job.')
    return upload_one(b, 'Blibli', BLIBLI_SEP, ('Completed',))[1] + '.'


def figures(channel_id):
    return sql(f"""select count(*), coalesce(sum(gmv_2),0), coalesce(sum(total_quantity),0),
        (select count(*) from royal_canin.t_order_detail d join royal_canin.t_order x using (order_id)
         where x.channel_id={channel_id}) from royal_canin.t_order where channel_id={channel_id}""")[0]


def ord13(b):
    before = figures(1)
    info, detail = upload_one(b, 'Shopee', SHOPEE_JUL, ('Completed',))
    after = figures(1)
    names = 'orders, GMV, quantity, lines'
    assert before == after, f'{names} changed {before} -> {after}'
    return f'{detail.split(",")[0]}. Shopee {names} unchanged: {after} (read from the database).'


def ord14(b):
    split = sql("""select o.order_no, d.line_key, d.quantity, d.gmv_1, p.sku_master_code
        from royal_canin.t_order_detail d join royal_canin.t_order o using (order_id)
        join royal_canin.m_sku p on p.sku_id=d.sku_id where d.is_bundle order by o.order_no, d.line_key limit 3""")
    if not split:
        raise Blocked('No order uploaded after the bundles were saved contains a bundle.')
    total = scalar('select count(*) from royal_canin.t_order_detail where is_bundle')
    bad = scalar("""with g as (
        select d.order_id, split_part(d.line_key,'#',1) k, sum(d.gmv_1) v from royal_canin.t_order_detail d
        where d.is_bundle group by 1,2) select count(*) from g where v is null or v < 0""")
    assert bad == '0', f'{bad} split bundle lines have no value'
    return (f'{total} component lines come from bundle lines, e.g. (order, line, qty, value, SKU): {split}. '
            'Read from the database.'), ('The order-total-unchanged check needs the source line; see the '
                                         'data reconciliation in the summary.')


# ================================================================ SKU review

def open_review(page, upload_id):
    info = upload_info(upload_id)
    pipeline_row(page, info['file'], 'Paused').get_by_role('button', name='Validate & Sanitize').click()
    modal = page.locator('.ant-modal', has_text='SKU review')
    modal.get_by_text('UNMAPPED SKUS').wait_for()
    return modal


def pending_items(modal):
    return modal.locator('.ant-modal-body button[type=button]').filter(has_text=re.compile(r'Pending|New SKU|→'))


def rev01(b):
    ids = queue_files(b.session(), 'Shopee', [SHOPEE_NEW])
    state['rev'] = ids[0]
    info, detail = finish(ids[0], ('Paused',))
    text = row_text(b.session(), info)
    loaded = scalar(f'select count(*) from royal_canin.t_order o join royal_canin.log_etl_run r on '
                    f'r.run_id=o.etl_run_id where r.upload_id={lit(ids[0])}')
    assert info['pending'] == '3' and '3 SKUs need review' in text and 'Validate & Sanitize' in text, text
    return f'{detail}. Row: "{text}". {loaded} orders of known SKUs already loaded.', (
        'The demo file holds only the three altered listings, so there are no known-SKU lines to load early.')


def rev02(b):
    page = b.session()
    modal = open_review(page, state['rev'])
    pending_items(modal).first.click()
    body = ' '.join(modal.inner_text().split())
    for part in ('UNMAPPED SKUS (3)', 'INCOMING LISTING', 'Seller SKU', 'Platform SKU', 'Order lines',
                 'First order', 'Last order', 'SUGGESTED BY NAME SIMILARITY'):
        assert part in body, f'"{part}" missing from the window'
    n = modal.locator('.ant-radio-wrapper', has_text='name match').count()
    assert 1 <= n <= 3, f'{n} suggestions'
    state['rev_listings'] = sql(f"""select m.seller_sku, m.product_name from royal_canin.log_sku_match m
        join royal_canin.log_sku_match_upload u using (match_id)
        where u.upload_id={lit(state['rev'])} and m.status='PENDING' order by m.match_id""")
    return f'3 unmapped listings; detail shows the incoming listing and {n} suggestion(s).'


def pick_listing(modal, word):
    item = pending_items(modal).filter(has_text=re.compile(word, re.I)).first
    item.click()
    return item


def rev03(b):
    modal = b.session().locator('.ant-modal', has_text='SKU review')
    pick_listing(modal, 'kitten')
    options = modal.locator('.ant-radio-wrapper', has_text='name match')
    offered = [' '.join(t.split()) for t in options.all_inner_texts()]
    plain = next((i for i, t in enumerate(offered) if 'kitten' in t.lower() and '-FG' not in t
                  and '2k' in t.lower().replace(' ', '')), None)
    assert plain is not None, f'no plain Kitten 2kg SKU among the suggestions: {offered}'
    code = re.search(r'SKU-\d+', offered[plain]).group(0)
    options.nth(plain).locator('input').check()
    state['rev_mapped'] = code
    state['rev_mapped_master'] = scalar(f'select master_sku from royal_canin.m_sku where sku_master_code={lit(code)}')
    expect(modal).to_contain_text('1 of 3 decided')
    return f'Suggestions: {offered}. Chose {code} (suggestion {plain + 1}); marked "→ {code}".', (
        f'The script names SKU-00010; on this clean database the same product is {code}.')


def rev06(b):
    modal = b.session().locator('.ant-modal', has_text='SKU review')
    button = modal.get_by_role('button', name='Approve & Resume ETL')
    expect(modal).to_contain_text('1 of 3 decided')
    expect(button, 'Approve enabled with undecided listings').to_be_disabled()
    return 'With 1 of 3 decided the counter shows it and Approve & Resume ETL is disabled.', (
        'Enabled at 3 of 3 is verified in REV-07.')


def rev04(b):
    page = b.session()
    modal = page.locator('.ant-modal', has_text='SKU review')
    pick_listing(modal, 'poodle')
    modal.locator('.ant-radio-wrapper', has_text='Map to another SKU').click()
    target = sql(f"""select sku_master_code, master_sku, product_name from royal_canin.m_sku
        where product_name ilike '%poodle%' and master_sku is not null order by sku_id limit 1""")[0]
    found = []
    select = modal.locator('.ant-select').last
    select.click()
    for label, query in (('SKU ID', target[0]), ('seller SKU', target[1]), ('product name', target[2][:25])):
        select.locator('input').fill(query)
        option = page.locator('.ant-select-item-option', has_text=target[0])
        option.first.wait_for()
        found.append(f'{label} "{query}" finds {target[0]}')
    page.locator('.ant-select-item-option', has_text=target[0]).first.click()
    expect(modal).to_contain_text(f'→ {target[0]}')
    return '; '.join(found) + f'; picked as the decision (→ {target[0]}).'


def rev05(b):
    modal = b.session().locator('.ant-modal', has_text='SKU review')
    pick_listing(modal, 'persian')
    name = 'UAT Persian Adult 400g new SKU'
    modal.locator('.ant-radio-wrapper', has_text='Register as a new SKU').click()
    modal.get_by_placeholder('Product name of the new SKU').fill(name)
    state['rev_new'] = name
    expect(pending_items(modal).filter(has_text=re.compile('persian', re.I)).first).to_contain_text('New SKU')
    return f'Listing marked "New SKU" with the edited name "{name}".'


def rev07(b):
    page = b.session()
    modal = page.locator('.ant-modal', has_text='SKU review')
    expect(modal).to_contain_text('3 of 3 decided')
    before = scalar('select count(*) from royal_canin.t_order_detail')
    modal.get_by_role('button', name='Approve & Resume ETL').click()
    pop = page.locator('.ant-popconfirm')
    question = ' '.join(pop.inner_text().split())
    pop.get_by_role('button', name='Approve').click()
    message = toast(page)
    info, detail = finish(state['rev'], ('Completed',), 900)
    after = scalar('select count(*) from royal_canin.t_order_detail')
    assert int(after) > int(before), f'no held lines were loaded ({before} -> {after})'
    return f'Confirmation: "{question}". "{message}". {detail}; order lines {before} -> {after}.'


def sku_row(b, code, page=None):
    page = page or b.session()
    goto(page, '/sku')
    filter_column(page, 'SKU ID', 'SKU ID', code)
    row = rows(page).filter(has_text=code)
    row.first.wait_for()
    return page, row.first


def open_detail(b, code):
    page, row = sku_row(b, code)
    row.get_by_role('button', name='Row actions').click()
    pick_menu(page, 'Show detail')
    modal = page.locator('.ant-modal', has_text=code).first
    modal.locator('.ant-table-row').first.wait_for()
    return page, modal


def tab_rows(modal, name):
    modal.get_by_role('tab', name=name).click()
    pane = modal.locator('.ant-tabs-tabpane-active, .ant-tabs-content-active').first
    pane.locator('.ant-table-row').first.wait_for()
    return pane, [' '.join(t.split()) for t in pane.locator('.ant-table-row').all_inner_texts()]


def rev08(b):
    code = state.get('rev_mapped')
    if not code or 'rev' not in state:
        raise Blocked('REV-07 did not complete with a Map decision.')
    _, modal = open_detail(b, code)
    _, history = tab_rows(modal, 'SKU History')
    _, platforms = tab_rows(modal, 'SKU Platform')
    incoming = [s for s, n in state['rev_listings'] if 'kitten' in n.lower()]
    master = scalar(f'select master_sku from royal_canin.m_sku where sku_master_code={lit(code)}')
    assert any(incoming[0] in t for t in history + platforms), f'{incoming[0]} not on {code}: {history}'
    assert any('Not master code' in t for t in platforms), f'listing not flagged as non-master: {platforms}'
    assert master == state['rev_mapped_master'], f'master code changed to {master}'
    return (f'{code}: {incoming[0]} added as a non-master code ({len(platforms)} listings, {len(history)} '
            f'history rows); master code still {master}.')


def rev09(b):
    name = state.get('rev_new')
    if not name:
        raise Blocked('No new SKU was registered.')
    page = b.session()
    goto(page, '/sku')
    filter_column(page, 'Product Name', 'product name', name)
    row = rows(page).filter(has_text=name)
    row.first.wait_for()
    text = ' '.join(row.first.inner_text().split())
    code = re.search(r'SKU-\d+', text).group(0)
    _, modal = open_detail(b, code)
    _, platforms = tab_rows(modal, 'SKU Platform')
    assert 'RC-PERSIAN-AD-400' in text and platforms, f'{text} / {platforms}'
    return f'New master SKU "{text}" with listing {platforms}.'


def paused_copy(tag):
    """A Shopee export with listings nobody has resolved yet (changed seller SKUs and names)."""
    wb = openpyxl.load_workbook(SHOPEE_NEW)
    ws = wb.worksheets[0]
    head = [c.value for c in ws[1]]
    sku, name, order = (head.index(h) + 1 for h in ('Nomor Referensi SKU', 'Nama Produk', 'No. Pesanan'))
    for r in range(2, ws.max_row + 1):
        ws.cell(r, sku).value = f'{ws.cell(r, sku).value}-{tag}'
        ws.cell(r, name).value = f'{ws.cell(r, name).value} {tag}'
        ws.cell(r, order).value = f'{ws.cell(r, order).value}{tag}'
    DATA.mkdir(exist_ok=True)
    path = DATA / f'Order.all.paused_{tag}.xlsx'
    wb.save(path)
    return path


def rev10(b):
    ids = queue_files(b.session(), 'Shopee', [paused_copy('UATM')])
    info = wait_upload(ids[0], 900)
    if info['status'] != 'Paused':
        raise Blocked(f"Could not produce a Paused upload (status {info['status']}).")
    page = member(b)
    button = pipeline_row(page, info['file'], 'Paused').get_by_role('button', name='Validate & Sanitize')
    if not button.count():
        return 'A Member gets no Validate & Sanitize button.'
    button.click()
    modal = page.locator('.ant-modal', has_text='SKU review')
    modal.get_by_text('UNMAPPED SKUS').wait_for()
    for i in range(pending_items(modal).count()):
        pending_items(modal).nth(i).click()
        fixed = modal.get_by_text('Owns this seller SKU')
        if not fixed.count():
            modal.locator('.ant-radio-wrapper', has_text='Register as a new SKU').click()
    approve = modal.get_by_role('button', name='Approve & Resume ETL')
    if approve.is_disabled():
        return 'The Member can open the window but cannot approve.'
    approve.click()
    with page.expect_response('**/sku-review/resolve') as res:
        page.locator('.ant-popconfirm').get_by_role('button', name='Approve').click()
    status = res.value.status
    assert status == 200, f'the Member could not approve: HTTP {status}'
    info = finish(ids[0], timeout=900)[1]
    return f'A Member decided every listing and approved it (HTTP {status}). {info}.'


# ================================================================ bundling

def bundle_file(name, lines):
    DATA.mkdir(exist_ok=True)
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(['Bundle SKU', 'Bundle Product Name', 'Line No', 'Component SKU', 'Component Product Name',
               'Qty', 'Unit Price'])
    for line in lines:
        ws.append(line)
    wb.save(DATA / name)
    return DATA / name


def bundles_page(b):
    page = b.session()
    goto(page, '/sku-bundling')
    return page


def open_upload(b, path=None):
    page = bundles_page(b)
    page.get_by_role('button', name='Upload Bundle File').click()
    modal = page.locator('.ant-modal', has_text='Upload SKU Bundling')
    if path:
        choose_bundle(page, modal, path)
    return page, modal


def choose_bundle(page, modal, path):
    with page.expect_response('**/bundles/upload') as res:
        modal.locator('input[type=file]').set_input_files(str(path))
    res.value.finished()
    page.wait_for_timeout(700)


def summary(modal):
    return texts(modal.locator('.ant-statistic'))


def save_bundles(page, modal):
    modal.get_by_role('button', name='Save Bundles').click()
    with page.expect_response('**/bundles/upload') as res:
        page.locator('.ant-popconfirm').get_by_role('button', name='Save').click()
    assert res.value.ok, f'save failed: HTTP {res.value.status} {res.value.text()[:300]}'
    message = toast(page)
    modal.wait_for(state='hidden')
    return message


def expand_bundle(b, code):
    page = bundles_page(b)
    filter_column(page, 'Latest Seller SKU', 'seller SKU', code)
    row = rows(page).first
    row.wait_for()
    row.locator('.ant-table-row-expand-icon').click()
    inner = page.locator('.ant-table-expanded-row').first
    inner.locator('.ant-table-row').first.wait_for()
    lines = [' '.join(t.split()) for t in inner.locator('.ant-table-row').all_inner_texts()]
    total = texts(inner.locator('.ant-table-summary tr'))
    return lines, total


DEMO_BUNDLE = '12550150+12550050'


def bun01(b):
    lines, total = expand_bundle(b, DEMO_BUNDLE)
    head = texts(b.session().locator('.ant-table-expanded-row .ant-table-thead').first)
    for column in ('Qty', 'Unit Price', 'Subtotal', 'Price Ratio'):
        assert column in head, head
    assert '100.00%' in total, total
    return f'Components: {lines}. Total row: {total}.'


def bun02(b):
    path = bundle_file('bundle_nested.xlsx', [
        ['UAT-BOX-12', 'UAT box of 12 packs', 1, DEMO_BUNDLE, 'UAT pack that is itself a bundle', 12, 1000]])
    page, modal = open_upload(b, path)
    save_bundles(page, modal)
    lines, _ = expand_bundle(b, 'UAT-BOX-12')
    assert any('nested' in t.lower() for t in lines), f'no nested_bundle tag: {lines}'
    return f'Component is tagged: {lines}.'


def bun03(b):
    page = bundles_page(b)
    with page.expect_download() as download:
        page.locator('a', has_text='Download Sample').click()
    head = [c.value for c in openpyxl.load_workbook(saved(download.value)).worksheets[0][1]]
    expected = ['Bundle SKU', 'Bundle Product Name', 'Line No', 'Component SKU', 'Component Product Name',
                'Qty', 'Unit Price']
    assert head[:7] == expected, head
    page, modal = open_upload(b)
    names = []
    for label in ('Sample (.xlsx)', 'Sample (.csv)'):
        with page.expect_download() as download:
            modal.locator('a', has_text=label).click()
        names.append(download.value.suggested_filename)
    return f'Template columns {head}; dialog samples download: {names}.'


def bun04(b):
    page, modal = open_upload(b, DEMO / 'bundle_demo_with_errors.xlsx')
    alert = ' '.join(modal.locator('.ant-alert-error').inner_text().split())
    assert 'must be fixed before saving' in alert, alert
    expect(modal.get_by_role('button', name='Save Bundles')).to_be_disabled()
    return f'"{alert}"; Save Bundles is disabled.'


def bun05(b):
    page = b.session()
    modal = page.locator('.ant-modal', has_text='Upload SKU Bundling')
    if not modal.count():
        page, modal = open_upload(b)
    expect(modal.get_by_text('Choose Another File')).to_be_visible()
    choose_bundle(page, modal, DEMO / 'bundle_demo.xlsx')
    expect(modal.locator('.ant-alert-error')).to_have_count(0)
    figures_ = summary(modal)
    for title in ('Bundles', 'Components', 'Replaced', 'New bundles', 'New SKUs'):
        assert title in figures_, figures_
    modal.locator('.ant-table-row').first.click()
    lines = texts(modal.locator('.ant-table-expanded-row .ant-table-row'))
    assert '%' in lines, lines
    return f'No errors. Summary: {figures_}. First bundle: {lines}.'


def bun06(b):
    page = b.session()
    modal = page.locator('.ant-modal', has_text='Upload SKU Bundling')
    if not modal.count():
        page, modal = open_upload(b, DEMO / 'bundle_demo.xlsx')
    message = save_bundles(page, modal)
    lines, total = expand_bundle(b, DEMO_BUNDLE)
    button = bundles_page(b).get_by_role('button', name=re.compile('Re-split status'))
    button.wait_for()
    return f'"{message}"; {DEMO_BUNDLE} lists {len(lines)} components ({total}); Re-split status button shown.'


def preview(b, path):
    page, modal = open_upload(b, path)
    collapse = modal.locator('.ant-collapse-header', has_text='Warnings')
    if collapse.count():
        collapse.click()
        page.wait_for_timeout(400)
    modal.locator('.ant-collapse').wait_for()
    body = ' '.join(modal.inner_text().split())
    return page, modal, body


def open_first_item(page, modal):
    modal.locator('.ant-table-row').first.click()
    lines = modal.locator('.ant-table-expanded-row .ant-table-row')
    lines.first.wait_for()
    return [' '.join(t.split()) for t in lines.all_inner_texts()]


def bun07(b):
    path = bundle_file('bundle_warnings.xlsx', [
        ['UAT-WARN', 'UAT first name', 1, 'UAT-C1', 'UAT component 1', None, 1000],
        ['UAT-WARN', 'UAT second name', 2, 'UAT-C2', 'UAT component 2', 0, 2000]])
    page, modal, body = preview(b, path)
    lines = open_first_item(page, modal)
    name = modal.locator('.ant-table-row').first.inner_text()
    assert 'counted as 1' in body and 'another name' in body, body[:600]
    assert 'UAT first name' in name, name
    expect(modal.get_by_role('button', name='Save Bundles')).to_be_enabled()
    warnings = re.findall(r'Row \d+: [^R]*', body)
    return f'Saveable with warnings {warnings}; Qty counted as 1 ({lines}); first name used.'


def bun08(b):
    path = bundle_file('bundle_lineno.xlsx', [
        ['UAT-LINE', 'UAT line numbers', None, 'UAT-C1', 'UAT component 1', 1, 1000],
        ['UAT-LINE', 'UAT line numbers', None, 'UAT-LINE', 'itself', 1, 1000],
        ['UAT-LINE', 'UAT line numbers', None, 'UAT-C2', 'UAT component 2', 1, 1000]])
    page, modal, body = preview(b, path)
    lines = open_first_item(page, modal)
    assert len(lines) == 2 and lines[0].startswith('1 ') and lines[1].startswith('2 '), lines
    assert 'skipped' in body, body[:600]
    return f'Line numbers filled 1, 2; the self-component row is skipped with a warning. {lines}'


def bun09(b):
    path = bundle_file('bundle_price.xlsx', [
        ['UAT-PRICE', 'UAT price rules', 1, 'UAT-C1', 'UAT component 1', 1, 1000],
        ['UAT-PRICE', 'UAT price rules', 2, 'UAT-C2', 'UAT component 2', 1, None],
        ['UAT-PRICE', 'UAT price rules', 3, '37/B999999', 'B - UAT free gift', 1, 500]])
    page, modal, body = preview(b, path)
    lines = open_first_item(page, modal)
    assert any('component price missing' in t for t in lines), f'empty price not flagged: {lines}'
    gift = next(t for t in lines if '37/B999999' in t.upper())
    assert 'Free' in gift and '0.00%' in gift, gift
    return f'Empty price flagged; free gift priced 0 with ratio 0%. {lines}'


def bun10(b):
    def lines(code, comps):
        return [[code, f'UAT bundle {code}', i, c, f'UAT component {c}', 1, 1000 * i]
                for i, c in enumerate(comps, 1)]
    page, modal = open_upload(b, bundle_file('bundle_ab.xlsx',
                                             lines('UAT-A', ['UAT-C1', 'UAT-C2', 'UAT-C3'])
                                             + lines('UAT-B', ['UAT-C1', 'UAT-C2'])))
    save_bundles(page, modal)
    before_b, _ = expand_bundle(b, 'UAT-B')
    page, modal = open_upload(b, bundle_file('bundle_a2.xlsx', lines('UAT-A', ['UAT-C1', 'UAT-C3'])))
    figures_ = summary(modal)
    assert 'Replaced 1' in figures_, figures_
    save_bundles(page, modal)
    a, _ = expand_bundle(b, 'UAT-A')
    after_b, _ = expand_bundle(b, 'UAT-B')
    assert len(a) == 2 and after_b == before_b, f'A {a}; B {before_b} -> {after_b}'
    return f'Preview "{figures_}"; A now has 2 components, B unchanged.'


def loaded_bundles():
    """Turn two seller SKUs that already have order lines into bundles, so there is something to re-split."""
    if state.get('loaded_bundles'):
        return state['loaded_bundles']
    codes = [r[0] for r in sql("""select s.master_sku from royal_canin.t_order_detail d
        join royal_canin.m_sku s using (sku_id)
        where s.master_sku is not null and not exists (select 1 from royal_canin.m_sku_bundle x
              where x.bundle_sku_id=s.sku_id or x.component_sku_id=s.sku_id)
        group by 1 order by count(*) desc limit 2""")]
    if len(codes) < 2:
        raise Blocked('No loaded order lines for two seller SKUs that could be bundles.')
    state['loaded_bundles'] = codes
    return codes


def resplit_drawer(b):
    page = bundles_page(b)
    page.get_by_role('button', name=re.compile('Re-split status')).click()
    drawer = page.locator('.ant-drawer-section')
    drawer.locator('.ant-table-row').first.wait_for()
    return page, drawer


def drawer_rows(drawer):
    return [' '.join(t.split()) for t in drawer.locator('.ant-table-row').all_inner_texts()]


def bun11(b):
    page, drawer = resplit_drawer(b)
    table = drawer_rows(drawer)
    assert any('Not re-split' in t for t in table), table
    return f'Drawer lists the changed bundles: {table[:4]}{" ..." if len(table) > 4 else ""}'


def wait_resplit(page, drawer, code_filter=None, timeout=900):
    start = time.time()
    while time.time() - start < timeout:
        drawer.get_by_role('button', name='Refresh').click()
        page.wait_for_timeout(5000)
        table = [t for t in drawer_rows(drawer) if not code_filter or code_filter in t]
        if table and not any(s in t for t in table for s in ('Waiting', 'Running', 'Not re-split')):
            return table
    raise AssertionError(f'still not finished after {timeout}s: {drawer_rows(drawer)}')


def bun12(b):
    codes = loaded_bundles()
    lines = [[code, f'UAT resplit {code}', i, c, f'UAT component {c}', 1, 1000]
             for code in codes for i, c in enumerate(['UAT-C1', 'UAT-C2'], 1)]
    page, modal = open_upload(b, bundle_file('bundle_loaded.xlsx', lines))
    save_bundles(page, modal)
    total = scalar('select sum(gmv_2) from royal_canin.t_order')
    page, drawer = resplit_drawer(b)
    first = drawer.locator('.ant-table-row', has_text=f'UAT resplit').first
    if not first.count():
        first = drawer.locator('.ant-table-row', has_text='Not re-split').first
    sku = re.search(r'SKU-\d+', first.inner_text()).group(0)
    first.get_by_role('button', name='Re-split').click()
    message = toast(page)
    ok = page.locator('.ant-popconfirm')
    if ok.count():
        ok.get_by_role('button', name='OK').click()
    table = wait_resplit(page, drawer, sku)
    assert 'Done' in table[0] and 'line(s)' in table[0], table
    assert scalar('select sum(gmv_2) from royal_canin.t_order') == total, 'order totals changed'
    return f'"{message}"; {table[0]}. Order GMV total unchanged.', (
        'The row button re-splits at once: there is no OK confirmation as written in the test steps.')


def bun13(b):
    page, drawer = resplit_drawer(b)
    drawer.get_by_role('button', name='Re-split all open').click()
    page.locator('.ant-popconfirm').get_by_role('button', name='OK').click()
    message = toast(page)
    table = wait_resplit(page, drawer)
    done = sum('Done' in t for t in table)
    assert done == len(table), table
    return f'"{message}"; all {done} listed bundles are Done with a Result count.'


# ================================================================ traffic

def load_traffic(page, marketplace, files):
    goto(page, '/upload-traffic')
    choose_marketplace(page, marketplace)
    page.locator('input[type=file]').set_input_files([str(f) for f in files])
    n = len(files)
    page.get_by_role('button', name=f'Load {n} file').click()
    alerts = page.locator('.view-container > .card > .ant-alert')
    expect(alerts).to_have_count(n, timeout=120_000)
    return [' '.join(t.split()) for t in alerts.all_inner_texts()]


def history_text(page, name):
    page.wait_for_load_state('networkidle')
    card = page.locator('.pipeline-card')
    row = rows(card).filter(has_text=name.replace(' ', '_')).first
    row.wait_for()
    return ' '.join(row.inner_text().split())


def loaded_ok(b, marketplace, path, expect_days=None):
    page = b.session()
    alert = load_traffic(page, marketplace, [path])[0]
    assert 'days loaded' in alert, alert
    if expect_days:
        assert f'{expect_days} days loaded' in alert, alert
    row = history_text(page, path.name)
    assert 'Loaded' in row, row
    return f'"{alert}". History: "{row}".'


def trf01(b):
    return loaded_ok(b, 'Shopee', DEMO / 'traffic_overview_20260901_20260930.xlsx', 30)


def trf02(b):
    path = DEMO / 'traffic_overview_20260901_20260930.xlsx'
    alert = load_traffic(b.session(), 'Shopee', [path])[0]
    assert '0 new day(s), 30 updated' in alert, alert
    dup = scalar("select count(*) - count(distinct (channel_id, period_start)) from royal_canin.t_traffic")
    assert dup == '0', f'{dup} duplicate days'
    return f'"{alert}". No duplicate days.'


def trf03(b):
    return loaded_ok(b, 'Tokopedia', DEMO / 'Tokped_Traffic_2026.xlsx')


def trf04(b):
    return loaded_ok(b, 'TikTok Shop', TRAFFIC / 'Shop_Performance_TT_202611.xlsx')


def trf05(b):
    return loaded_ok(b, 'Lazada', TRAFFIC / 'Metrik-Lazada-202611.xls')


def trf06(b):
    return loaded_ok(b, 'Blibli', TRAFFIC / 'Blibli Seller Analytics - Traffic - Nov 2026.xlsx')


def trf07(b):
    before = scalar('select count(*) from royal_canin.t_traffic')
    page = b.session()
    alert = load_traffic(page, 'Shopee', [SHOPEE_JUL])[0]
    staged = texts(page.locator('.staged-file'))
    assert 'not loaded' in alert and scalar('select count(*) from royal_canin.t_traffic') == before, alert
    page.get_by_role('button', name='Clear').click()
    assert page.locator('.staged-file').count() == 0, 'Clear did not remove the row'
    expected = ("No 'Date' / 'Visitors' header found", "No 'All' sheet found")
    assert any(e in alert for e in expected), f'the message does not say the format is wrong: "{staged}"'
    return f'Nothing loaded: "{alert}". Clear removes the row.'


def trf08(b):
    page = b.session()
    goto(page, '/upload-traffic')
    page.locator('input[type=file]').set_input_files(str(DEMO / 'notes.txt'))
    message = toast(page)
    assert 'unsupported file type (.xlsx, .xls, .csv only)' in message, message
    return f'Refused: "{message}".'


def trf09(b):
    files = [TRAFFIC / 'Shop_Performance_TT_202610.xlsx', TRAFFIC / 'Shop_Performance_TT_202611.xlsx']
    alerts = load_traffic(b.session(), 'TikTok Shop', files)
    assert all('days loaded' in a for a in alerts), alerts
    return ' / '.join(alerts)


# ================================================================ merge & split

def candidates():
    """SKUs outside any bundle, with listings and order lines: safe to merge and split."""
    return sql("""select s.sku_master_code, s.sku_id, s.master_sku, s.product_name,
          (select count(*) from royal_canin.m_platform_sku p where p.sku_id=s.sku_id) n
        from royal_canin.m_sku s
        where not exists (select 1 from royal_canin.m_sku_bundle x
                          where x.bundle_sku_id=s.sku_id or x.component_sku_id=s.sku_id)
          and exists (select 1 from royal_canin.t_order_detail d where d.sku_id=s.sku_id)
          and s.master_sku is not null and s.master_sku not like '%+%'
        order by n desc, s.sku_id""")


def used():
    return state.setdefault('used_skus', [])


def open_merge(b, code):
    page, row = sku_row(b, code)
    row.get_by_role('button', name='Row actions').click()
    pick_menu(page, 'Merge')
    modal = page.locator('.ant-modal', has_text=f'Merge {code}')
    modal.locator('.sku-change-options').wait_for()
    return page, modal


def suggestions(modal):
    items = modal.locator('.sku-change-option', has_text='name match')
    return items, [' '.join(t.split()) for t in items.all_inner_texts()]


def merge_preview(page, modal):
    """Selects the first target the app accepts; returns (code of the other SKU, summary)."""
    items, offered = suggestions(modal)
    alert = modal.locator('.ant-alert-warning')
    for i, text in enumerate(offered):
        items.nth(i).locator('input').check()
        page.wait_for_timeout(1500)
        if alert.count():
            code = re.search(r'SKU-\d+', text).group(0)
            if code not in used():
                return code, ' '.join(alert.inner_text().split())
    raise Blocked(f'No suggested SKU can be merged: {offered or "no suggestion"}; '
                  f'{texts(modal.locator(".ant-alert-error"))}')


def free_pair():
    """A SKU whose merge dialog offers a mergeable suggestion."""
    for c in candidates():
        if c[0] not in used():
            yield c


def sku01(b):
    target = candidates()[0]
    page = b.session()
    seen = []
    for header, label, value in (('SKU ID', 'SKU ID', target[0]), ('Latest Seller SKU', 'seller SKU', target[2]),
                                 ('Product Name', 'product name', target[3][:25])):
        goto(page, '/sku')
        total = page.locator('.ant-pagination-total-text').inner_text()
        filter_column(page, header, label, value)
        filtered = page.locator('.ant-pagination-total-text').inner_text()
        assert rows(page).filter(has_text=target[0]).count(), f'{label} "{value}" does not find {target[0]}'
        assert filtered != total, f'{label} filter returns everything'
        th = page.locator('th', has_text=header).first
        th.locator('.ant-table-filter-trigger').click()
        page.locator('.ant-table-filter-dropdown:visible').get_by_role('button', name='Reset').click()
        expect(page.locator('.ant-pagination-total-text')).to_have_text(total)
        seen.append(f'{label} "{value}": {filtered}, reset -> {total}')
    return '; '.join(seen)


def sku02(b):
    code = candidates()[0][0]
    _, modal = open_detail(b, code)
    pane, history = tab_rows(modal, 'SKU History')
    buttons = pane.get_by_role('button', name='Split').count()
    _, platforms = tab_rows(modal, 'SKU Platform')
    assert buttons and any('Latest' in t for t in platforms), f'{buttons} Split buttons; {platforms}'
    return f'{code}: {len(history)} history rows with {buttons} Split buttons; listings: {platforms[:3]}.'


def sku03(b):
    for c in free_pair():
        page, modal = open_merge(b, c[0])
        items, offered = suggestions(modal)
        if offered:
            try:
                other, _ = merge_preview(page, modal)
            except Blocked:
                page.keyboard.press('Escape')
                continue
            modal.locator('.ant-radio-wrapper', has_text='Merge with another SKU').click()
            select = modal.locator('.ant-select')
            select.click()
            select.locator('input').fill(other)
            page.locator('.ant-select-item-option', has_text=other).first.wait_for()
            state['merge1'] = [c[0], other]
            scores = [int(s) for t in offered for s in re.findall(r'(\d+)% name match', t)]
            assert scores == sorted(scores, reverse=True), f'not ranked: {scores}'
            return f'{c[0]} suggestions ranked {scores}%: {offered}; search finds {other}.'
        page.keyboard.press('Escape')
    raise Blocked('No SKU has a merge suggestion.')


def snapshot(*codes):
    in_ = ','.join(lit(c) for c in codes)
    return sql(f"""select sku_master_code,
        (select count(*) from royal_canin.m_sku_alias a where a.sku_id=s.sku_id),
        (select count(*) from royal_canin.m_platform_sku p where p.sku_id=s.sku_id),
        (select count(*) from royal_canin.t_order_detail d where d.sku_id=s.sku_id)
        from royal_canin.m_sku s where sku_master_code in ({in_}) order by 1""")


def sku04(b):
    source, other = state['merge1']
    before = snapshot(source, other)
    page, modal = open_merge(b, source)
    modal.locator('.sku-change-option', has_text=other).locator('input').check() \
        if modal.locator('.sku-change-option', has_text=other).count() else None
    alert = modal.locator('.ant-alert-warning')
    alert.wait_for()
    text = ' '.join(alert.inner_text().split())
    for label in ('Seller SKUs', 'Listings', 'Order lines', 'History versions'):
        assert label in text, text
    modal.get_by_role('button', name='Cancel').click()
    assert snapshot(source, other) == before, 'data changed after Cancel'
    return f'Summary: "{text}". After Cancel both SKUs are unchanged: {before}.'


def wait_change(kind, timeout=600):
    start = time.time()
    while True:
        status, message = sql(f'select status, coalesce(message,\'\') from royal_canin.log_sku_change '
                              f"where kind={lit(kind)} order by change_id desc limit 1")[0]
        if status in ('DONE', 'FAILED') or time.time() - start > timeout:
            assert status == 'DONE', f'order line move is {status}: {message}'
            return status
        time.sleep(5)


def do_merge(page, modal):
    modal.get_by_role('button', name='Merge', exact=True).click()
    question = ' '.join(page.locator('.ant-popconfirm').inner_text().split())
    with page.expect_response(re.compile(r'/merge$')) as res:
        page.locator('.ant-popconfirm').get_by_role('button', name='Merge').click()
    assert res.value.ok, f'merge refused: {res.value.text()[:300]}'
    message = toast(page)
    wait_change('MERGE')
    return question, message


def code_count(code):
    return scalar(f'select count(*) from royal_canin.m_sku where sku_master_code={lit(code)}')


def sku05(b):
    source, target = state['merge1']
    before = dict((r[0], [int(v) for v in r[1:]]) for r in snapshot(source, target))
    page, modal = open_merge(b, source)
    option = modal.locator('.sku-change-option', has_text=target)
    if option.count():
        option.locator('input').check()
    else:
        modal.locator('.ant-radio-wrapper', has_text='Merge with another SKU').click()
        select = modal.locator('.ant-select')
        select.click()
        select.locator('input').fill(target)
        page.locator('.ant-select-item-option', has_text=target).first.click()
    modal.locator('.ant-alert-warning').wait_for()
    state['merged_codes'] = [r[0] for r in sql(f"""select sku_code from royal_canin.m_sku_alias a
        join royal_canin.m_sku s using (sku_id) where s.sku_master_code={lit(source)}""")]
    question, message = do_merge(page, modal)
    used().extend([source, target])
    state['kept'] = target
    after = [int(v) for v in snapshot(target)[0][1:]]
    total = [a + c for a, c in zip(before[source], before[target])]
    assert code_count(source) == '0', f'{source} still exists'
    assert after == total, f'{target} has (codes, listings, lines) {after}, expected {total}'
    return f'{source} merged into {target} ("{message}"); {source} deleted; {target} now has codes/listings/lines {after}.'


def sku06(b):
    for c in free_pair():
        page, modal = open_merge(b, c[0])
        try:
            other, _ = merge_preview(page, modal)
        except Blocked:
            page.keyboard.press('Escape')
            continue
        modal.locator('.sku-change-direction button').click()
        alert = modal.locator('.ant-alert-warning')
        expect(alert).to_contain_text(re.compile(f'{other} moves into {c[0]}'))
        text = ' '.join(alert.inner_text().split())
        _, message = do_merge(page, modal)
        used().extend([c[0], other])
        assert code_count(c[0]) == '1' and code_count(other) == '0', 'wrong SKU was deleted'
        return f'Summary before confirming: "{text}". {c[0]} kept, {other} deleted ("{message}").'
    raise Blocked('No second mergeable pair.')


def open_split(b, code, prefer=None):
    page, modal = open_detail(b, code)
    pane, _ = tab_rows(modal, 'SKU History')
    row = pane.locator('.ant-table-row', has_text=prefer).first if prefer else None
    if row is None or not row.count():
        row = pane.locator('.ant-table-row').filter(has=page.get_by_role('button', name='Split')).first
    row_text_ = ' '.join(row.inner_text().split())
    row.get_by_role('button', name='Split').click()
    split = page.locator('.ant-modal', has_text=f'Split {code}').last
    split.locator('.sku-change-section-title').first.wait_for()
    return page, split, row_text_


def do_split(page, split):
    info = split.locator('.ant-alert-info')
    info.wait_for()
    preview_ = ' '.join(info.inner_text().split())
    with page.expect_response(re.compile(r'/split$')) as res:
        split.get_by_role('button', name='Split').click()
    assert res.value.ok, f'split refused: {res.value.text()[:300]}'
    message = toast(page)
    wait_change('SPLIT')
    return preview_, message


def splittable(minimum=2, skip=()):
    for c in candidates():
        if c[0] not in skip and int(c[4]) >= minimum:
            return c[0]
    raise Blocked('No SKU with two or more listings left.')


def sku07(b):
    code = state.get('kept') or splittable()
    state['split_from'] = code
    _, split, row = open_split(b, code)
    checked = texts(split.locator('.sku-change-option').filter(has=split.page.locator('.ant-checkbox-checked')))
    body = ' '.join(split.inner_text().split())
    assert f'Move off {code}'.lower() in body.lower() and checked and 'order lines' in body, body[:500]
    return f'Opened from "{row}"; pre-selected: {checked}.'


def sku08(b):
    code = state['split_from']
    prefer = next((c for c in state.get('merged_codes', [])), None)
    page, split, row = open_split(b, code, prefer)
    name = 'UAT split SKU'
    split.get_by_placeholder('Product name of the new SKU').fill(name)
    preview_, message = do_split(page, split)
    new = re.search(r'SKU-\d+', message).group(0)
    state['split_new'] = new
    used().append(new)
    lines = snapshot(code, new)
    goto(page, '/sku')
    filter_column(page, 'SKU ID', 'SKU ID', new)
    expect(rows(page).first).to_contain_text(name)
    return f'Preview "{preview_}". "{message}". (SKU, codes, listings, lines): {lines}.'


def sku09(b):
    code = splittable(skip={state.get('split_new')})
    target = next(c[0] for c in candidates() if c[0] not in (code, state.get('split_new')))
    count = scalar('select count(*) from royal_canin.m_sku')
    before = snapshot(code, target)
    page, split, row = open_split(b, code)
    split.locator('.ant-radio-wrapper', has_text='Split and merge into another SKU').click()
    select = split.locator('.ant-select')
    select.click()
    select.locator('input').fill(target)
    page.locator('.ant-select-item-option', has_text=target).first.click()
    preview_, message = do_split(page, split)
    assert scalar('select count(*) from royal_canin.m_sku') == count, 'a new SKU was created'
    after = snapshot(code, target)
    assert after != before, 'nothing moved'
    return f'"{message}"; no new SKU. {before} -> {after}.'


def sku10(b):
    code = state.get('kept')
    moved = state.get('merged_codes')
    if not code or not moved:
        raise Blocked('SKU-05 did not merge.')
    still = [c for c in moved if scalar(f"""select count(*) from royal_canin.m_sku_alias a join royal_canin.m_sku s
        using (sku_id) where s.sku_master_code={lit(code)} and a.sku_code={lit(c)}""") == '1']
    if not still:
        return (f'The items of the merged SKU ({moved}) were already separated again into '
                f'{state.get("split_new")} by the SKU-08 split; the old SKU ID is not restored.')
    page, split, row = open_split(b, code, still[0])
    split.get_by_placeholder('Product name of the new SKU').fill('UAT re-separated SKU')
    _, message = do_split(page, split)
    return f'Items from the merged SKU ({still[0]}) are separated under a new ID: "{message}".'


def sku11(b):
    page = b.session()
    goto(page, '/sku')
    page.get_by_role('button', name=re.compile('Merge & split log')).click()
    drawer = page.locator('.ant-drawer-section')
    drawer.locator('.ant-table-row').first.wait_for()
    table = drawer_rows(drawer)
    n = int(scalar('select count(*) from royal_canin.log_sku_change'))
    assert len(table) == min(n, 20), f'{len(table)} rows shown, {n} changes recorded'
    assert all(ADMIN[0] in t and re.search(r'20\d\d', t) for t in table), table
    return f'{n} changes listed with user, time and status: {table}.', (
        'No failed row occurred, so the retry button was not exercised.')


# ================================================================ end to end

def resolve_all(b, upload_ids):
    """Admin decides every pending listing: the top suggestion at 90%+ name match, else a new SKU."""
    page = b.session()
    goto(page, '/upload')
    done = []
    for upload_id in upload_ids:
        wait_upload(upload_id, 1800)
        if upload_info(upload_id)['status'] != 'Paused':
            continue
        status, body = api(page, 'GET', f'/upload/{upload_id}/sku-review')
        items = [i for i in body['data']['items'] if i['status'] == 'PENDING']
        if items:
            decisions = []
            for i in items:
                top = (i.get('candidates') or [None])[0]
                if i.get('sellerSkuOwner'):
                    decisions.append({'matchId': i['matchId'], 'action': 'map', 'skuId': i['sellerSkuOwner']['id']})
                elif top and top['score'] >= 0.9:
                    decisions.append({'matchId': i['matchId'], 'action': 'map', 'skuId': top['id']})
                else:
                    decisions.append({'matchId': i['matchId'], 'action': 'create'})
            status, body = api(page, 'POST', f'/upload/{upload_id}/sku-review/resolve', {'decisions': decisions})
        else:
            status, body = api(page, 'POST', f'/upload/{upload_id}/resume')
        assert status == 200, f'resolve {upload_id}: {status} {body}'
        done.append(f"{upload_info(upload_id)['file']}: {len(items)} listing(s)")
        wait_upload(upload_id, 900, done=('Completed', 'Failed'))
    return done


def e2e01(b):
    for step in ('TEAM-02', 'TEAM-08'):
        from uat_lib import results
        if results.get(step, {}).get('status') != 'Pass':
            raise Blocked(f'{step} (member account) did not pass.')
    page = member(b)
    log = ['1. Member account added and activated (TEAM-02/08)']
    goto(page, '/sku-bundling')
    page.get_by_role('button', name='Upload Bundle File').click()
    modal = page.locator('.ant-modal', has_text='Upload SKU Bundling')
    choose_bundle(page, modal, DEMO / 'bundle_demo.xlsx')
    log.append('2. Member: ' + save_bundles(page, modal))

    batches = [('Shopee', sorted((ORDERS / 'Shopee.202610').glob('*.xlsx'))),
               ('Blibli', [ORDERS / 'BliBli-202610.xlsx']), ('Lazada', [ORDERS / 'Lazada-202610.xlsx']),
               ('Tokopedia', [ORDERS / 'Tokopedia-202610.xlsx']),
               ('TikTok Shop', [ORDERS / 'Tiktok-202610-11.xlsx'])]
    ids = []
    started = time.time()
    for marketplace, files in batches:
        ids += queue_files(page, marketplace, files)
    state['e2e'] = ids
    finals = [wait_upload(i, 5400) for i in ids]
    log.append(f'3. Member queued {len(ids)} order files; processed in {int(time.time() - started)}s: '
               f"{sum(f['status'] == 'Completed' for f in finals)} Completed, "
               f"{sum(f['status'] == 'Paused' for f in finals)} Paused, "
               f"{sum(f['status'] == 'Failed' for f in finals)} Failed")
    log.append(f'4. Admin resolved: {resolve_all(b, ids) or "nothing was Paused"}')
    bad = [f"{f['file']}: {f['error'][:150]}" for f in (upload_info(i) for i in ids) if f['status'] != 'Completed']

    for marketplace, name in (('Shopee', 'traffic_overview_20261001_20261031.xlsx'),
                              ('Tokopedia', 'Shop_Performance_Tokped_202610.xlsx'),
                              ('TikTok Shop', 'Shop_Performance_TT_202610.xlsx'),
                              ('Lazada', 'Metrik-Lazada-202610.xls'),
                              ('Blibli', 'Blibli Seller Analytics - Traffic - Oct 2026.xlsx')):
        alert = load_traffic(page, marketplace, [TRAFFIC / name])[0]
        if 'days loaded' not in alert:
            bad.append(f'{marketplace} traffic: {alert}')
    log.append('5. Member loaded October traffic of all five marketplaces')

    for c in free_pair():
        admin, modal = open_merge(b, c[0])
        try:
            other, _ = merge_preview(admin, modal)
        except Blocked:
            admin.keyboard.press('Escape')
            continue
        _, message = do_merge(admin, modal)
        used().extend([c[0], other])
        log.append(f'6. Admin merged {c[0]} into {other} ("{message}")')
        break
    else:
        bad.append('no duplicate SKU could be merged')
    assert not bad, '; '.join(log) + '. Failed: ' + '; '.join(bad)
    return '; '.join(log), 'Seller-centre figures were not provided, so month totals were not compared.'


GROUPS = {
    'team1': [('AUTH-01', auth01), ('AUTH-02', auth02), ('TEAM-01', team01), ('TEAM-02', team02),
              ('TEAM-03', team03), ('TEAM-04', team04), ('TEAM-05', team05), ('TEAM-06', team06),
              ('TEAM-07', team07), ('TEAM-08', team08), ('TEAM-09', team09), ('TEAM-10', team10),
              ('TEAM-11', team11), ('TEAM-12', team12), ('TEAM-13', team13), ('TEAM-14', team14)],
    'auth': [(f'AUTH-{i:02}', fn) for i, fn in enumerate(
        (auth03, auth04, auth05, auth06, auth07, auth08, auth09, auth10), start=3)],
    'ord': [('ORD-01', ord01), ('ORD-02', ord02), ('ORD-03', ord03), ('ORD-04', ord04), ('ORD-05', ord05),
            ('ORD-06', ord06), ('ORD-07', ord07), ('ORD-13', ord13)],
    'rev': [('REV-01', rev01), ('REV-02', rev02), ('REV-03', rev03), ('REV-06', rev06), ('REV-04', rev04),
            ('REV-05', rev05), ('REV-07', rev07), ('REV-08', rev08), ('REV-09', rev09), ('REV-10', rev10)],
    'ord2': [('ORD-08', ord08), ('ORD-09', ord09), ('ORD-10', ord10), ('ORD-11', ord11), ('ORD-12', ord12)],
    'bun': [('BUN-03', bun03), ('BUN-04', bun04), ('BUN-05', bun05), ('BUN-06', bun06), ('BUN-01', bun01),
            ('BUN-02', bun02), ('BUN-07', bun07), ('BUN-08', bun08), ('BUN-09', bun09), ('BUN-10', bun10),
            ('BUN-11', bun11), ('BUN-12', bun12), ('BUN-13', bun13)],
    'trf': [(f'TRF-{i:02}', fn) for i, fn in enumerate(
        (trf01, trf02, trf03, trf04, trf05, trf06, trf07, trf08, trf09), start=1)],
    'e2e': [('E2E-01', e2e01), ('ORD-14', ord14)],
    'sku': [(f'SKU-{i:02}', fn) for i, fn in enumerate(
        (sku01, sku02, sku03, sku04, sku05, sku06, sku07, sku08, sku09, sku10, sku11), start=1)],
}
# cases that hand an open dialog to the next case
KEEP_OPEN = {'REV-02', 'REV-03', 'REV-06', 'REV-04', 'REV-05', 'BUN-04', 'BUN-05'}


def main():
    wanted = sys.argv[1:] or list(GROUPS)
    with Browser() as browser:
        for name in wanted:
            cases = GROUPS[name] if name in GROUPS else [
                c for group in GROUPS.values() for c in group if c[0] == name]
            for case_id, fn in cases:
                run_case(browser, case_id, fn, close=case_id not in KEEP_OPEN)


if __name__ == '__main__':
    main()
