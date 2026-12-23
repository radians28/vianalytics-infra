"""uat/results/results.json -> a filled-in copy of the UAT workbook (the original is not changed).

    uat/.venv/bin/python uat/report.py
"""
import datetime as dt
import json
from collections import Counter

import openpyxl
from openpyxl.styles import Alignment, Font

from negative_cases import TITLES
from uat_lib import BASE, REAL, RESULTS, ROOT

SOURCE = REAL / 'UAT Script.xlsx'
TARGET = REAL / f'UAT Script - Results {dt.date.today():%Y-%m-%d}.xlsx'
TESTER = 'Claude Code (automated)'


def clip(text, limit=2000):
    return text if len(text) <= limit else text[:limit - 3] + '...'


def main():
    results = json.loads((RESULTS / 'results.json').read_text())
    defects_file = ROOT / 'defects.json'
    defects = json.loads(defects_file.read_text()) if defects_file.exists() else []
    by_case = {}
    for d in defects:
        for case_id in d['cases']:
            by_case.setdefault(case_id, []).append(d['id'])

    wb = openpyxl.load_workbook(SOURCE)
    today = f'{dt.date.today():%d-%b-%Y}'

    ws = wb['Test Cases']
    head = {c.value: c.column for c in ws[1]}
    for row in range(2, ws.max_row + 1):
        case_id = ws.cell(row, head['Test ID']).value
        r = results.get(case_id)
        if not r:
            continue
        status = r['status'] if r['status'] in ('Pass', 'Fail', 'Blocked', 'N/A', 'Not Run') else 'Blocked'
        remarks = ' '.join(x for x in (ws.cell(row, head['Remarks']).value, r['remarks']) if x)
        for column, value in (('Actual Result', clip(r['actual'])), ('Status', status), ('Tester', TESTER),
                              ('Test Date', today), ('Defect ID', ', '.join(by_case.get(case_id, []))),
                              ('Remarks', remarks)):
            cell = ws.cell(row, head[column])
            cell.value = value or None
            cell.alignment = Alignment(wrap_text=True, vertical='top')

    log = wb['Defect Log']
    cols = {c.value: c.column for c in log[4]}
    for n, d in enumerate(defects):
        row = 5 + n                                 # the first one replaces the EXAMPLE row
        for column, value in (('Defect ID', d['id']), ('Test ID', ', '.join(d['cases'])), ('Title', d['title']),
                              ('Severity', d['severity']), ('Description / Steps to reproduce', d['steps']),
                              ('Expected', d['expected']), ('Actual', d['actual']),
                              ('Screenshot / file', d.get('evidence', '')), ('Raised By', TESTER),
                              ('Status', d.get('status', 'Open')), ('Date Raised', today),
                              ('Resolution / Comments', d.get('comment', ''))):
            cell = log.cell(row, cols[column])
            cell.value = value or None
            cell.alignment = Alignment(wrap_text=True, vertical='top')

    info = wb['Instructions']
    info['C7'] = f'{BASE} (local UAT stack, project vianalytics-uat, new database vianalytics_uat)'
    info['C8'] = today
    info['C9'] = TESTER
    info['C10'] = '; '.join(f'{name} {rev}' for name, rev in revisions())

    neg = wb.create_sheet('Negative Tests', index=wb.sheetnames.index('Defect Log'))
    neg.append(['Test ID', 'Scenario', 'Status', 'Actual Result', 'Remarks', 'Defect ID'])
    for case_id in sorted(k for k in results if k.startswith('NEG-')):
        r = results[case_id]
        neg.append([case_id, TITLES.get(case_id, ''), r['status'], clip(r['actual']), r['remarks'],
                    ', '.join(by_case.get(case_id, []))])
    for cell in neg[1]:
        cell.font = Font(bold=True)
    for column, width in zip('ABCDEF', (13, 46, 9, 100, 40, 12)):
        neg.column_dimensions[column].width = width
    for row in neg.iter_rows(min_row=2):
        for cell in row:
            cell.alignment = Alignment(wrap_text=True, vertical='top')

    wb.save(TARGET)
    for label, keys in (('UAT', [k for k in results if not k.startswith('NEG-')]),
                        ('Negative', [k for k in results if k.startswith('NEG-')])):
        print(label, len(keys), dict(Counter(results[k]['status'] for k in keys)))
    print('saved', TARGET)


def revisions():
    import subprocess
    repo = ROOT.parent
    for name, path in (('root', repo), ('svc', repo / 'vianalytics-svc'), ('ui', repo / 'vianalytics-ui')):
        yield name, subprocess.run(['git', '-C', str(path), 'rev-parse', '--short', 'HEAD'],
                                   capture_output=True, text=True).stdout.strip()


if __name__ == '__main__':
    main()
