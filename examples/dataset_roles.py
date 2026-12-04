#!/usr/bin/env python
"""
Demo of DataSet users and roles (admin, manager, worker).

Run it from a terminal (PowerShell, cmd, bash...) -- it is a Python script, so
do not paste its contents into the terminal:

    python examples/dataset_roles.py

It creates "roles_demo.db", "roles_demo_recycle_bin.db" and "orders_export.csv"
in the current directory, starting from scratch on every run.
"""
import os
import sys

# Use this project's code, even if a different version of peewee is installed.
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from playhouse.dataset import ADMIN
from playhouse.dataset import AccessError
from playhouse.dataset import AuthenticationError
from playhouse.dataset import DataSet
from playhouse.dataset import MANAGER
from playhouse.dataset import PermissionDenied
from playhouse.dataset import WORKER

DB_FILE = 'roles_demo.db'
DB_URL = 'sqlite:///' + DB_FILE
RECYCLE_BIN_FILE = 'roles_demo_recycle_bin.db'  # Deleted data goes here.
EXPORT_FILE = 'orders_export.csv'


def attempt(description, action):
    """Run an action and report whether it was allowed or denied."""
    try:
        result = action()
    except AccessError as exc:
        print('  DENIED   %-32s (%s)' % (description, exc))
    else:
        extra = '' if result is None else ' -> %s' % (result,)
        print('  ALLOWED  %-32s%s' % (description, extra))


def setup():
    # Start fresh so the demo can be run repeatedly.
    for filename in (DB_FILE, RECYCLE_BIN_FILE, EXPORT_FILE):
        if os.path.exists(filename):
            os.remove(filename)

    print('1. Admin sets up the users and the data')
    db = DataSet(DB_URL)
    db.create_user('alice', 'alice-pw', role=ADMIN)  # First user: an admin.
    db.login('alice', 'alice-pw')
    db.create_user('bob', 'bob-pw', role=MANAGER)
    db.create_user('carol', 'carol-pw', role=WORKER)

    # Only an admin may create tables; workers and managers use existing ones.
    orders = db['orders']
    orders.insert(item='widget', qty=3)
    orders.insert(item='gadget', qty=5)
    orders.insert(item='gizmo', qty=1)
    for user in db.users():
        print('   user: %-6s role: %s' % (user.username, user.role))
    print('   created table "orders" with %d rows' % len(orders))
    db.close()


def anonymous_and_bad_login():
    print('\n2. Nobody logged in / wrong password')
    db = DataSet(DB_URL)
    attempt('open "orders" without login', lambda: db['orders'])
    try:
        db.login('carol', 'wrong-password')
    except AuthenticationError as exc:
        print('  DENIED   %-32s (%s)' % ('login with wrong password', exc))
    db.close()


def session(step, username, password):
    print('\n%s. Logged in as %s' % (step, username))
    db = DataSet(DB_URL)
    user = db.login(username, password)
    print('   role: %s' % user.role)
    orders = db['orders']

    attempt('read all orders', lambda: len(list(orders)))
    attempt('export orders to CSV', lambda: db.freeze(
        orders.all(), format='csv', filename=EXPORT_FILE))
    attempt('insert an order', lambda: orders.insert(item='doohickey', qty=2))
    attempt('update an order', lambda: orders.update(
        item='widget', qty=4, columns=['item']))
    attempt('delete an order', lambda: orders.delete(item='doohickey'))
    # Use per-user names, so each session really attempts a *new* column/table.
    attempt('add a new column', lambda: orders.insert(
        item='x', **{'note_' + username: 'hello'}))
    attempt('create a new table', lambda: db['invoices_' + username])
    attempt('list users', lambda: [u.username for u in db.users()])
    db.close()


def main():
    setup()
    anonymous_and_bad_login()
    session(3, 'alice', 'alice-pw')
    session(4, 'bob', 'bob-pw')
    session(5, 'carol', 'carol-pw')

    print('\nExported file %s:' % os.path.abspath(EXPORT_FILE))
    with open(EXPORT_FILE, newline='') as fh:
        for line in fh.read().splitlines():
            print('   ' + line)
    print('Database: %s' % os.path.abspath(DB_FILE))


if __name__ == '__main__':
    main()
