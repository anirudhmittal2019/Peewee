#!/usr/bin/env python
"""
Demo of the DataSet recycle bin:

* Soft delete (the default): deleted rows and dropped tables are moved to a
  separate recycle-bin database, can be restored, and are permanently removed
  after 30 days.
* Hard delete: rows and tables are deleted permanently, bypassing the recycle
  bin, so it does not grow.

Run it from a terminal (PowerShell, cmd, bash...) -- it is a Python script, so
do not paste its contents into the terminal:

    python examples/dataset_recycle_bin.py

It creates "recycle_demo.db" and "recycle_demo_recycle_bin.db" in the current
directory, starting from scratch on every run.
"""
import os
import sys

# Use this project's code, even if a different version of peewee is installed.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from playhouse.dataset import ADMIN
from playhouse.dataset import DataSet
from playhouse.dataset import MANAGER
from playhouse.dataset import PermissionDenied
from playhouse.dataset import WORKER

DB_FILE = 'recycle_demo.db'
RECYCLE_BIN_FILE = 'recycle_demo_recycle_bin.db'
DB_URL = 'sqlite:///' + DB_FILE


def show_bin(db):
    items = db.recycle_bin.items()
    if not items:
        print('   recycle bin: (empty)')
    for item in items:
        print('   recycle bin item %d: %-5s from "%s", %d row(s), deleted by '
              '%s, expires %s UTC' % (
                  item.id, item.kind, item.table, item.rows, item.deleted_by,
                  item.expires_at.strftime('%Y-%m-%d %H:%M')))


def denied(description, action):
    try:
        action()
    except PermissionDenied as exc:
        print('   DENIED: %s (%s)' % (description, exc))
    else:
        print('   unexpectedly allowed: %s' % description)


def main():
    for filename in (DB_FILE, RECYCLE_BIN_FILE):
        if os.path.exists(filename):
            os.remove(filename)

    print('1. Admin sets up users and data')
    db = DataSet(DB_URL)
    db.create_user('alice', 'alice-pw', role=ADMIN)
    db.login('alice', 'alice-pw')
    db.create_user('bob', 'bob-pw', role=MANAGER)
    db.create_user('carol', 'carol-pw', role=WORKER)
    orders = db['orders']
    for item, qty in (('widget', 3), ('gadget', 5), ('gizmo', 1)):
        orders.insert(item=item, qty=qty)
    print('   orders: %s' % [row['item'] for row in orders])
    db.close()

    print('\n2. Manager (bob) deletes an order')
    db = DataSet(DB_URL)
    db.login('bob', 'bob-pw')
    db['orders'].delete(item='gadget')
    print('   orders: %s' % [row['item'] for row in db['orders']])
    show_bin(db)
    item = db.recycle_bin.items()[0]
    print('   deleted data is kept: %s' % db.recycle_bin.rows(item.id))
    db.close()

    print('\n3. Worker (carol) cannot see or restore deleted data')
    db = DataSet(DB_URL)
    db.login('carol', 'carol-pw')
    denied('view recycle bin', lambda: db.recycle_bin.items())
    denied('restore', lambda: db.restore(item.id))
    db.close()

    print('\n4. Admin (alice) drops the whole "orders" table')
    db = DataSet(DB_URL)
    db.login('alice', 'alice-pw')
    table_item = db.drop_table('orders')
    print('   tables now: %s' % db.tables)
    show_bin(db)
    db.close()

    print('\n5. Manager (bob) may restore rows, but not tables')
    db = DataSet(DB_URL)
    db.login('bob', 'bob-pw')
    denied('restore table', lambda: db.restore(table_item))
    db.close()

    print('\n6. Admin (alice) restores the table, then bob restores his row')
    db = DataSet(DB_URL)
    db.login('alice', 'alice-pw')
    print('   restored table with %d row(s)' % db.restore(table_item))
    db.login('bob', 'bob-pw')
    print('   restored %d row(s)' % db.restore(item.id))
    print('   orders: %s' % sorted(row['item'] for row in db['orders']))
    show_bin(db)
    db.close()

    print('\n7. Soft delete vs. hard delete')
    db = DataSet(DB_URL)
    db.login('alice', 'alice-pw')
    with db.transaction():
        for i in range(2000):
            db['logs'].insert(kind='debug' if i % 2 else 'trace',
                              message='log line %d ' % i + 'x' * 500)
    db.close()

    db = DataSet(DB_URL)
    db.login('bob', 'bob-pw')
    denied('manager hard delete', lambda: db['logs'].hard_delete())
    db.close()

    def bin_size():
        return '%d KB' % (os.path.getsize(RECYCLE_BIN_FILE) // 1024)

    db = DataSet(DB_URL)
    db.login('alice', 'alice-pw')
    print('   recycle bin file: %s' % bin_size())
    count = db['logs'].soft_delete(kind='debug')
    print('   soft deleted %d rows -> restorable; recycle bin file: %s'
          % (count, bin_size()))
    count = db['logs'].hard_delete(kind='trace')
    print('   hard deleted %d rows -> gone for good; recycle bin file: %s'
          % (count, bin_size()))
    db.drop_table('logs', hard=True)
    print('   hard dropped table "logs" -> gone for good')
    show_bin(db)
    db.recycle_bin.empty()  # Admin only: permanently empty the recycle bin.
    print('   emptied the recycle bin -> recycle bin file: %s' % bin_size())
    db.close()

    print('\n8. Items are permanently removed once they are too old')
    db = DataSet(DB_URL)
    db.login('alice', 'alice-pw')
    db['orders'].delete(item='gizmo')
    show_bin(db)
    db.close()
    # Normally items are kept for 30 days. Re-opening with recycle_days=0
    # simulates the 30 days having passed: expired items are purged on open.
    db = DataSet(DB_URL, recycle_days=0)
    db.login('alice', 'alice-pw')
    print('   ...30 days later:')
    show_bin(db)
    db.close()

    print('\nMain database:         %s' % os.path.abspath(DB_FILE))
    print('Recycle bin database:  %s' % os.path.abspath(RECYCLE_BIN_FILE))


if __name__ == '__main__':
    main()
