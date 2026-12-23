"""October order files against what was loaded: order count and gross value (price before discount x qty).

    uat/.venv/bin/python uat/reconcile.py      (writes uat/results/reconcile.json)
"""
import json

from python_calamine import CalamineWorkbook

from uat_lib import REAL, RESULTS, lit, sql

ORDERS = REAL / 'orders'
# channel -> files, order number column, gross value of a row
SOURCES = {
    'SHOPEE': (sorted((ORDERS / 'Shopee.202610').glob('*.xlsx')), 'No. Pesanan',
               lambda r: number(r['Harga Awal']) * number(r['Jumlah'])),
    'TOKOPEDIA': ([ORDERS / 'Tokopedia-202610.xlsx'], 'Order ID',
                  lambda r: number(r['SKU Subtotal Before Discount'])),
    'LAZADA': ([ORDERS / 'Lazada-202610.xlsx'], 'orderNumber', None),
    'BLIBLI': ([ORDERS / 'BliBli-202610.xlsx'], 'Nomor pesanan', None),
}


def number(value):
    if isinstance(value, (int, float)):
        return float(value)
    return float(str(value or 0).replace('.', '').replace(',', '.') or 0)


def main():
    out = {}
    for channel, (files, key, value) in SOURCES.items():
        orders, gross = set(), 0.0
        for path in files:
            rows = CalamineWorkbook.from_path(str(path)).get_sheet_by_index(0).to_python()
            head = [str(h) for h in rows[0]]
            column = key or next((h for h in head if h.lower().replace('.', '').strip()
                                  in ('no order', 'no pesanan', 'order id', 'nomor order')), None)
            if column is None:
                out[channel] = {'note': f'order number column not found in {head[:12]}'}
                break
            for cells in rows[1:]:
                row = dict(zip(head, cells))
                order = str(row[column]).strip().removesuffix('.0')
                if not any(c.isdigit() for c in order):      # description row
                    continue
                orders.add(order)
                if value:
                    gross += value(row)
        else:
            stored = sql(f"""select o.order_no, coalesce(sum(d.gmv_1),0) from royal_canin.t_order o
                join royal_canin.m_channel c using (channel_id)
                left join royal_canin.t_order_detail d using (order_id)
                where c.channel_code={lit(channel)} group by 1""")
            found = [float(total) for order, total in stored if order in orders]
            loaded, total = len(found), sum(found)
            out[channel] = {'orders_in_files': len(orders), 'orders_loaded': int(loaded)}
            if value:
                out[channel].update(gross_in_files=round(gross), gross_loaded=round(float(total)))
    (RESULTS / 'reconcile.json').write_text(json.dumps(out, indent=1))
    print(json.dumps(out, indent=1))


if __name__ == '__main__':
    main()
