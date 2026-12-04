#!/usr/bin/env python
"""
Demo: processing large tables in chunks, PySpark-style.

Run it from a terminal (PowerShell, cmd, bash...):

    python examples/dataset_big_data.py            # 200,000 rows
    python examples/dataset_big_data.py 1000000    # 1 million rows

It creates "big_demo.db" (plus its recycle bin) and "big_demo_*.csv" files in
the current directory, starting from scratch on every run.
"""
import csv
import os
import sys
import time

# Use this project's code, even if a different version of peewee is installed.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from playhouse.dataset import DataSet

DB_FILE = 'big_demo.db'
INPUT_CSV = 'big_demo_input.csv'
OUTPUT_CSV = 'big_demo_export.csv'


# Functions used with executor='process' must be defined at the top level of
# the module, so that worker processes can import them.
def fingerprint(rows):
    """CPU-heavy pure-Python work for one chunk (standing in for e.g. text
    cleaning, parsing or scoring). Runs in a worker process."""
    result = {}
    for row in rows:
        h = 0
        for ch in row['sku'] * 30:
            h = (h * 31 + ord(ch)) % 1000003
        result[row['id']] = h
    return result


def timed(label, fn):
    start = time.perf_counter()
    result = fn()
    print('   %-46s %6.2fs' % (label, time.perf_counter() - start))
    return result


def main(count):
    for filename in (DB_FILE, 'big_demo_recycle_bin.db', INPUT_CSV,
                     OUTPUT_CSV):
        if os.path.exists(filename):
            os.remove(filename)

    print('1. Create a CSV file with %d rows' % count)
    regions = ('north', 'south', 'east', 'west')
    with open(INPUT_CSV, 'w', newline='') as fh:
        writer = csv.writer(fh)
        writer.writerow(['sku', 'region', 'qty', 'price'])
        for i in range(count):
            writer.writerow(['SKU%07d' % i, regions[i % 4], i % 50,
                             (i % 1000) / 10.0])

    db = DataSet('sqlite:///' + DB_FILE)
    db.query('CREATE TABLE sales (id INTEGER PRIMARY KEY, sku TEXT, '
             'region TEXT, qty INTEGER, price REAL)')
    sales = db['sales']

    print('\n2. Loading data')
    slow = 500
    timed('insert() one row at a time (%d rows only!)' % slow,
          lambda: [sales.insert(sku='x', region='x', qty=0, price=0)
                   for _ in range(slow)])
    timed('the same %d rows with insert_many()' % slow,
          lambda: sales.insert_many({'sku': 'x', 'region': 'x', 'qty': 0,
                                     'price': 0} for _ in range(slow)))
    sales.hard_delete()
    loaded = timed('thaw(): import the CSV (batched)',
                   lambda: sales.thaw(format='csv', filename=INPUT_CSV,
                                      batch_size=5000))
    print('   -> %d rows loaded' % loaded)

    print('\n3. Reading in chunks (only one chunk in memory at a time)')
    def read_chunks():
        n = 0
        for chunk in sales.chunks(50000):
            n += len(chunk)
        return n
    print('   -> %d rows read' % timed('chunks(50000)', read_chunks))

    print('\n4a. Simple totals: let the database do the work (fastest)')
    totals = timed('SQL: SUM(qty * price) GROUP BY region', lambda: db.query(
        'SELECT region, SUM(qty * price) FROM sales GROUP BY region'
    ).fetchall())
    for region, revenue in totals:
        print('   -> %-6s revenue %14.2f' % (region, revenue))

    print('\n4b. Heavy per-row Python work: process chunks in parallel '
          '(like PySpark mapPartitions)')
    def merge(partials):
        merged = {}
        for part in partials:
            merged.update(part)
        return merged
    one = timed('map_chunks(fingerprint), 1 worker',
                lambda: merge(sales.map_chunks(fingerprint)))
    workers = max(2, min(8, os.cpu_count() or 2))
    many = timed('map_chunks(fingerprint), %d worker processes' % workers,
                 lambda: merge(sales.map_chunks(fingerprint, workers=workers,
                                                executor='process')))
    assert one == many
    print('   -> %d rows processed, same results either way' % len(many))

    print('\n5. Updating rows chunk by chunk (one transaction per chunk)')
    def discount():
        changed = 0
        for chunk in sales.chunks(10000, region='north'):
            with db.transaction():  # One commit per chunk, not per row.
                for row in chunk:
                    sales.update(id=row['id'], price=row['price'] * 0.9,
                                 columns=['id'])
                    changed += 1
        return changed
    print('   -> %d rows updated' % timed('10% discount for region=north',
                                         discount))

    print('\n6. Export and delete')
    timed('freeze(): export to CSV (streamed)',
          lambda: db.freeze(sales.all(), format='csv', filename=OUTPUT_CSV))
    deleted = timed('soft delete region=south (restorable)',
                    lambda: sales.delete(region='south'))
    print('   -> %d rows moved to the recycle bin' % deleted)
    db.close()

    print('\nFiles: %s, %s, %s' % (os.path.abspath(DB_FILE), INPUT_CSV,
                                   OUTPUT_CSV))


# Required for executor='process' on Windows: worker processes import this
# module, and must not re-run the demo.
if __name__ == '__main__':
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 200000)
