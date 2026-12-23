"""Negative cases (NEG-*), not part of the UAT workbook. Run make_negative_data.py first.

    uat/.venv/bin/python uat/negative_cases.py             # all
    uat/.venv/bin/python uat/negative_cases.py trf bun     # only these groups
"""
import sys

from playwright.sync_api import expect

from uat_lib import (NEG, Browser, api, choose_marketplace, goto, lit, login, queue_files, run_case,
                     scalar, sql, state, texts, toast, wait_upload)
from uat_run import choose_bundle, load_traffic, member, open_upload

# ---------------------------------------------------------------- order files

# id -> (file, what it is)
ORDER_FILES = {
    'NEG-ORD-03': ('ord_empty_0byte.xlsx', 'empty (0 byte) file'),
    'NEG-ORD-04': ('ord_corrupt.xlsx', 'random bytes named .xlsx'),
    'NEG-ORD-05': ('ord_header_only.xlsx', 'Shopee header with no order rows'),
    'NEG-ORD-06': ('ord_missing_column.xlsx', 'column "Nomor Referensi SKU" removed'),
    'NEG-ORD-07': ('ord_scientific_ids.xlsx', 'order numbers damaged to 2.30114E+13'),
    'NEG-ORD-08': ('ord_bad_values.xlsx', 'impossible date, quantity "two", price "free"'),
}
order_uploads = {}


def queue_bad_orders(b):
    """All bad order files at once: each failing one takes two retries, about 10 minutes."""
    ids = queue_files(b.session(), 'Shopee', [NEG / name for name, _ in ORDER_FILES.values()])
    order_uploads.update(zip(ORDER_FILES, ids))


def rejected_at_once(name):
    def case(b):
        page = b.session()
        goto(page, '/upload')
        before = scalar('select count(*) from public.upload_progress')
        page.locator('input[type=file]').set_input_files(str(NEG / name))
        message = toast(page)
        assert 'unsupported file type' in message, message
        assert scalar('select count(*) from public.upload_progress') == before, 'it was queued'
        return f'Refused before upload: "{message}".'
    return case


def bad_order(case_id):
    def case(b):
        name, what = ORDER_FILES[case_id]
        upload_id = order_uploads[case_id]
        info = wait_upload(upload_id, 1800)
        loaded = int(scalar(f'select count(*) from royal_canin.t_order o join royal_canin.log_etl_run r on '
                            f'r.run_id=o.etl_run_id where r.upload_id={lit(upload_id)}'))
        detail = (f"{what}: status {info['status']}, {info['processed'] or 0} rows read, {loaded} orders loaded. "
                  f"Stored error: {info['error'][:220] or 'none'}")
        assert loaded == 0, f'bad data was loaded. {detail}'
        if case_id == 'NEG-ORD-05' and info['status'] == 'Completed':
            return detail, 'An empty export ends Completed; consider a "no orders found" warning.'
        if case_id == 'NEG-ORD-08':             # accepted: every row is counted as rejected
            rejected = scalar(f"select meta_data->'orders'->'SHOPEE'->>'rejected' from public.upload_progress "
                              f'where upload_id={lit(upload_id)}')
            assert info['status'] == 'Completed' and int(rejected) == info['processed'], (rejected, detail)
            return (f'{detail}. {rejected} rows recorded as rejected.',
                    'Accepted behaviour. The count is stored with the upload; the pipeline table does not show it.')
        assert info['status'] == 'Failed', f'not reported as a failure. {detail}'
        page = b.session()
        goto(page, '/upload')
        shown = ' '.join(page.locator('.failure-reason').all_inner_texts())
        reason = info['error'].split(': ', 1)[-1].splitlines()[0]
        assert reason[:60] in shown, f'the pipeline does not show the reason. {detail}'
        return f'{detail}. The pipeline shows the reason.'
    return case


def oversize(b):
    page = b.session()
    goto(page, '/upload')
    before = scalar('select count(*) from public.upload_progress')
    page.locator('input[type=file]').set_input_files(str(NEG / 'ord_over_50mb.csv'))
    page.get_by_role('button', name='Queue 1 file').click()
    item = page.locator('.staged-file-failed')
    item.wait_for(timeout=120_000)
    text = texts(item)
    assert scalar('select count(*) from public.upload_progress') == before, 'it was queued'
    assert any(w in text.lower() for w in ('large', 'size', '50')), (
        f'Refused and nothing queued, but the message does not say the file is too big: "{text}"')
    return f'Refused: "{text}".'


# ---------------------------------------------------------------- traffic files

def traffic_counts():
    return sql('select count(*), coalesce(sum(visitor),0) from royal_canin.t_traffic')[0]


def bad_traffic(name, expected):
    def case(b):
        before = traffic_counts()
        alert = load_traffic(b.session(), 'Shopee', [NEG / name])[0]
        assert traffic_counts() == before, f'data was loaded: "{alert}"'
        assert 'not loaded' in alert and expected in alert, f'nothing loaded, but the message is "{alert}"'
        return f'Nothing loaded: "{alert}".'
    return case


def bad_traffic_rows(b):
    alert = load_traffic(b.session(), 'Shopee', [NEG / 'trf_bad_rows.xlsx'])[0]
    got = sql("""select t.period_start, t.visitor from royal_canin.t_traffic t where t.channel_id=1
                 and t.period_start between '2025-02-01' and '2025-03-31' order by 1""")
    assert got == [['2025-03-01', '100'], ['2025-03-05', '300']], f'loaded {got}: "{alert}"'
    for part in ('2 days loaded', 'skipped', 'more than once'):
        assert part in alert, alert
    return f'Good rows loaded {got}, the three bad rows skipped with reasons: "{alert}".'


# ---------------------------------------------------------------- bundle files

def bad_bundle(name, what):
    def case(b):
        before = scalar('select count(*)::text || \'/\' || (select count(*) from royal_canin.m_sku) '
                        'from royal_canin.m_sku_bundle')
        page, modal = open_upload(b)
        choose_bundle(page, modal, NEG / name)
        alert = modal.locator('.ant-alert-error')
        alert.first.wait_for()
        message = texts(alert)
        expect(modal.get_by_role('button', name='Save Bundles')).to_be_disabled()
        after = scalar('select count(*)::text || \'/\' || (select count(*) from royal_canin.m_sku) '
                       'from royal_canin.m_sku_bundle')
        assert before == after, f'master data changed {before} -> {after}'
        return f'{what}: "{message}"; Save Bundles disabled.'
    return case


# ---------------------------------------------------------------- sign-in and access

def empty_login(b):
    page = b.new_page()
    goto(page, '/login')
    page.click('button.login-submit')
    error = texts(page.locator('.login-error'))
    page.context.close()
    assert error == 'Please enter both email and password.', error
    return f'"{error}"'


def no_token(b):
    page = b.new_page()
    seen = {}
    for method, path, body in (('POST', '/sku-master', {}), ('POST', '/upload/progress', {}),
                               ('POST', '/user', {}), ('GET', '/sku-master/changes', None)):
        seen[f'{method} {path}'] = api(page, method, path, body)[0]
    page.context.close()
    assert set(seen.values()) == {401}, seen
    return f'All refused without signing in: {seen}.'


def forged_token(b):
    page = b.new_page()
    res = page.request.post('/api/sku-master', data={},
                            headers={'Authorization': 'Bearer eyJhbGciOiJub25lIn0.eyJyb2xlcyI6WyJhZG1pbiJdfQ.'})
    page.context.close()
    assert res.status == 401, f'HTTP {res.status}'
    return f'Unsigned token refused (HTTP {res.status}).'


def member_admin_calls(b):
    page = member(b)
    goto(page, '/upload')
    sku = int(scalar('select min(sku_id) from royal_canin.m_sku') or 1)
    seen = {}
    for label, method, path, body in (
            ('list members', 'POST', '/user', {}),
            ('add member', 'POST', '/user/register', {'user_email': 'uat.neg@example.com', 'user_first_name': 'a',
                                                       'user_last_name': 'b', 'user_role': 'admin'}),
            ('merge SKUs', 'POST', f'/sku-master/{sku}/merge', {'targetSkuId': sku + 1, 'mode': 'preview'}),
            ('split SKU', 'POST', f'/sku-master/{sku}/split',
             {'codes': [], 'listingIds': [], 'target': {'new': {'productName': 'x'}}, 'mode': 'preview'})):
        seen[label] = api(page, method, path, body)[0]
    assert set(seen.values()) == {403}, seen
    return f'All admin actions refused for a Member: {seen}.'


def bad_email(b):
    page = b.session()
    goto(page, '/team')
    status, body = api(page, 'POST', '/user/register', {'user_email': 'not-an-email', 'user_first_name': 'a',
                                                        'user_last_name': 'b', 'user_role': 'member'})
    assert status == 400, f'HTTP {status} {body}'
    assert scalar("select count(*) from public.team_member where user_email='not-an-email'") == '0'
    return f'Refused (HTTP {status}): {str(body)[:160]}'


GROUPS = {
    'access': [('NEG-ACC-01', empty_login), ('NEG-ACC-02', no_token), ('NEG-ACC-03', forged_token),
               ('NEG-ACC-04', member_admin_calls), ('NEG-ACC-05', bad_email)],
    'trf': [('NEG-TRF-01', bad_traffic('trf_no_header.xlsx', 'header found')),
            ('NEG-TRF-02', bad_traffic('trf_sales_overview.xlsx', "No 'All' sheet found")),
            ('NEG-TRF-03', bad_traffic('trf_header_only.xlsx', 'No daily traffic rows')),
            ('NEG-TRF-04', bad_traffic_rows),
            ('NEG-TRF-05', bad_traffic('trf_empty_0byte.xlsx', ''))],
    'bun': [('NEG-BUN-01', bad_bundle('bun_missing_columns.xlsx', 'Required columns missing')),
            ('NEG-BUN-02', bad_bundle('bun_header_only.xlsx', 'No component rows')),
            ('NEG-BUN-03', bad_bundle('bun_bad_qty.xlsx', 'Qty 1.5, -1, "two"')),
            ('NEG-BUN-04', bad_bundle('bun_empty_sku.xlsx', 'Empty bundle / component SKU')),
            ('NEG-BUN-05', bad_bundle('bun_bad_price.xlsx', 'Price -100, "abc"')),
            ('NEG-BUN-06', bad_bundle('bun_dup_line_no.xlsx', 'Line no used twice')),
            ('NEG-BUN-07', bad_bundle('bun_corrupt.xlsx', 'Corrupt workbook'))],
    'ord': [('NEG-ORD-01', rejected_at_once('ord_notes.txt')),
            ('NEG-ORD-02', rejected_at_once('ord_document.pdf')),
            ('NEG-ORD-09', oversize),
            *[(case_id, bad_order(case_id)) for case_id in ORDER_FILES]],
}
TITLES = {
    'NEG-ACC-01': 'Sign in with empty fields', 'NEG-ACC-02': 'API calls without a token',
    'NEG-ACC-03': 'API call with a forged token', 'NEG-ACC-04': 'Member calls admin-only APIs',
    'NEG-ACC-05': 'Add a member with a malformed e-mail',
    'NEG-TRF-01': 'Traffic file without the header', 'NEG-TRF-02': 'Shopee Sales Overview export',
    'NEG-TRF-03': 'Traffic header with no rows', 'NEG-TRF-04': 'Traffic file with bad and duplicate rows',
    'NEG-TRF-05': 'Empty traffic file',
    **{f'NEG-BUN-0{i}': t for i, t in enumerate(
        ('Bundle file without required columns', 'Bundle file with no rows', 'Bundle file with bad Qty',
         'Bundle file with empty SKUs', 'Bundle file with bad prices', 'Bundle file with a repeated Line No',
         'Corrupt bundle file'), 1)},
    'NEG-ORD-01': 'Text file as order export', 'NEG-ORD-02': 'PDF as order export',
    'NEG-ORD-09': 'Order file over 50 MB',
    **{k: 'Order file: ' + v[1] for k, v in ORDER_FILES.items()},
}


def main():
    wanted = sys.argv[1:] or list(GROUPS)
    with Browser() as browser:
        for name in wanted:
            if name == 'ord':
                queue_bad_orders(browser)
            for case_id, fn in GROUPS[name]:
                run_case(browser, case_id, fn)


if __name__ == '__main__':
    main()
