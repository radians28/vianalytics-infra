"""Negative UAT test files, written to uat/test_data/negative/.

Every file is derived from the demo files or generated, and each must be refused (or its bad rows
skipped) without loading wrong data. The cases that use them are in negative_cases.py.

    uat/.venv/bin/python uat/make_negative_data.py
"""
import csv
import os
import random
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parent
DEMO = ROOT.parent / 'analysis' / 'user_guide' / 'demo_files'
OUT = ROOT / 'test_data' / 'negative'

SHOPEE_DEMO = DEMO / 'Order.all.20260701_20260731_part_5_of_5.xlsx'
BUNDLE_HEADERS = ['Bundle SKU', 'Bundle Product Name', 'Line No', 'Component SKU',
                  'Component Product Name', 'Qty', 'Unit Price']


def xlsx(name: str, rows: list[list], sheet: str = 'Sheet1'):
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = sheet
    for row in rows:
        ws.append(row)
    wb.save(OUT / name)


def shopee_rows():
    wb = openpyxl.load_workbook(SHOPEE_DEMO)
    rows = wb.worksheets[0].iter_rows(values_only=True)
    header = list(next(rows))
    sample = [list(next(rows)) for _ in range(6)]
    wb.close()
    # no buyer data in the test files
    for row in sample:
        for col in ('Username (Pembeli)', 'Nama Penerima', 'No. Telepon', 'Alamat Pengiriman',
                    'Catatan dari Pembeli', 'No. Resi'):
            row[header.index(col)] = 'UAT'
    return header, sample


def orders():
    (OUT / 'ord_notes.txt').write_text('This is not a marketplace export.\n')
    (OUT / 'ord_document.pdf').write_bytes(b'%PDF-1.4\n% not an export\n%%EOF\n')
    (OUT / 'ord_empty_0byte.xlsx').write_bytes(b'')
    rnd = random.Random(7)
    (OUT / 'ord_corrupt.xlsx').write_bytes(bytes(rnd.randrange(256) for _ in range(20_000)))

    header, sample = shopee_rows()
    xlsx('ord_header_only.xlsx', [header], 'orders')

    drop = header.index('Nomor Referensi SKU')
    xlsx('ord_missing_column.xlsx',
         [[v for i, v in enumerate(r) if i != drop] for r in [header, *sample]], 'orders')

    bad = [list(r) for r in sample]
    for row in bad:
        row[header.index('No. Pesanan')] = '2.30114E+13'
    xlsx('ord_scientific_ids.xlsx', [header, *bad], 'orders')

    bad = [list(r) for r in sample]
    for n, row in enumerate(bad):
        row[header.index('No. Pesanan')] = f'260799UATBAD{n:02d}'
        row[header.index('Waktu Pesanan Dibuat')] = '31-31-2026 99:99'
        row[header.index('Jumlah')] = 'two'
        row[header.index('Harga Setelah Diskon')] = 'free'
    xlsx('ord_bad_values.xlsx', [header, *bad], 'orders')

    with open(OUT / 'ord_over_50mb.csv', 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(header)
        line = 'x' * 1000
        for _ in range(53 * 1024):
            w.writerow([line])


def traffic():
    title = [['Traffic Overview']]
    head = ['Date', 'Page Views', 'Visitors']
    xlsx('trf_no_header.xlsx', [['some', 'other', 'table'], ['a', 'b', 'c']], 'All')
    xlsx('trf_sales_overview.xlsx', [head, ['01-09-2026', '100', '999999']], 'Placed Order')
    xlsx('trf_header_only.xlsx', [*title, head], 'All')
    xlsx('trf_bad_rows.xlsx', [
        *title, head,
        ['01-03-2025', '10', '100'],
        ['02-03-2025', '10', 'many'],       # not a number -> skipped
        ['31-02-2025', '10', '100'],        # no such date -> skipped
        ['04-03-2025', '10', '-5'],         # negative -> skipped
        ['05-03-2025', '10', '200'],
        ['05-03-2025', '10', '300'],        # same day twice -> warning, last row used
    ], 'All')
    (OUT / 'trf_empty_0byte.xlsx').write_bytes(b'')


def bundles():
    ok = ['UAT-NEG-B1', 'UAT negative bundle', 1, 'UAT-NEG-C1', 'UAT component 1', 1, 1000]

    def rows(*changes):
        out = []
        for change in changes:
            row = list(ok)
            for i, v in change.items():
                row[i] = v
            out.append(row)
        return [BUNDLE_HEADERS, *out]

    xlsx('bun_missing_columns.xlsx', [['Bundle SKU', 'Bundle Product Name'], ['UAT-NEG-B1', 'x']])
    xlsx('bun_header_only.xlsx', [BUNDLE_HEADERS])
    xlsx('bun_bad_qty.xlsx', rows({5: 1.5}, {2: 2, 3: 'UAT-NEG-C2', 5: -1}, {2: 3, 3: 'UAT-NEG-C3', 5: 'two'}))
    xlsx('bun_empty_sku.xlsx', rows({0: None}, {2: 2, 3: None}))
    xlsx('bun_bad_price.xlsx', rows({6: -100}, {2: 2, 3: 'UAT-NEG-C2', 6: 'abc'}))
    xlsx('bun_dup_line_no.xlsx', rows({}, {3: 'UAT-NEG-C2'}))
    (OUT / 'bun_corrupt.xlsx').write_bytes(b'PK\x03\x04' + os.urandom(2000))


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    orders()
    traffic()
    bundles()
    for p in sorted(OUT.iterdir()):
        print(f'{p.stat().st_size:>11,}  {p.name}')


if __name__ == '__main__':
    main()
