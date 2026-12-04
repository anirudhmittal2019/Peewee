import csv
import datetime
import json
import operator
import os
import shutil
import tempfile
import uuid
from decimal import Decimal
from io import StringIO
from unittest import mock

from peewee import *
from peewee import ModelDelete
from playhouse.dataset import ADMIN
from playhouse.dataset import AuthenticationError
from playhouse.dataset import ColumnNotFound
from playhouse.dataset import DataSet
from playhouse.dataset import DataSetUser
from playhouse.dataset import MANAGER
from playhouse.dataset import PermissionDenied
from playhouse.dataset import READ
from playhouse.dataset import RecycleBin
from playhouse.dataset import RestoreError
from playhouse.dataset import TableNotFound
from playhouse.dataset import WORKER

from .base import BaseTestCase
from .base import ModelTestCase
from .base import TestModel
from .base import get_sqlite_db
from .base import requires_models
from .base import skip_if


db = get_sqlite_db()


class User(TestModel):
    username = TextField(primary_key=True)

class Note(TestModel):
    user = ForeignKeyField(User)
    content = TextField()
    timestamp = DateTimeField()
    status = IntegerField(default=1)
    data = BlobField()

class Category(TestModel):
    name = TextField()
    parent = ForeignKeyField('self', null=True)

class Bin(TestModel):
    data = BlobField()
    ts = DateTimeField()


def sum_n(rows):
    # Top-level, so it can be used with executor="process".
    return sum(row['n'] for row in rows)


class TestDataSet(ModelTestCase):
    database = db
    requires = [User, Note, Category]
    names = ['charlie', 'huey', 'peewee', 'mickey', 'zaizee']

    def setUp(self):
        for filename in self.db_files():
            if os.path.exists(filename):
                os.unlink(filename)
        super(TestDataSet, self).setUp()

        self.dataset = DataSet('sqlite:///%s' % self.database.database)

    def tearDown(self):
        self.dataset.close()
        super(TestDataSet, self).tearDown()
        recycle_bin = self.db_files()[1]
        if os.path.exists(recycle_bin):
            os.unlink(recycle_bin)

    def db_files(self):
        root, ext = os.path.splitext(self.database.database)
        return [self.database.database, root + '_recycle_bin' + ext]

    def test_create_index(self):
        users = self.dataset['users']
        users.insert(username='u0')

        users.create_index(['username'], True)
        with self.assertRaises(IntegrityError):
            users.insert(username='u0')

    def test_pass_database(self):
        db = SqliteDatabase(':memory:')
        dataset = DataSet(db)
        self.assertEqual(dataset._database_path, ':memory:')

        users = dataset['users']
        users.insert(username='charlie')
        self.assertEqual(list(users), [{'id': 1, 'username': 'charlie'}])

    def test_with_views(self):
        self.dataset.query('CREATE VIEW notes_public AS '
                           'SELECT content, timestamp FROM note '
                           'WHERE status = 1 ORDER BY timestamp DESC')
        try:
            self.assertTrue('notes_public' in self.dataset.views)
            self.assertFalse('notes_public' in self.dataset.tables)

            users = self.dataset['user']
            with self.dataset.transaction():
                users.insert(username='charlie')
                users.insert(username='huey')

            notes = self.dataset['note']
            for i, (ct, st) in enumerate([('n1', 1), ('n2', 2), ('n3', 1)]):
                notes.insert(content=ct, status=st, user_id='charlie',
                             timestamp=datetime.datetime(2022, 1, 1 + i),
                             data=b'')

            self.assertFalse('notes_public' in self.dataset)

            # Create a new dataset instance with views enabled.
            dataset = DataSet(self.dataset._database, include_views=True)
            self.assertTrue('notes_public' in dataset)
            public = dataset['notes_public']
            self.assertEqual(public.columns, ['content', 'timestamp'])
            self.assertEqual(list(public), [
                {'content': 'n3', 'timestamp': datetime.datetime(2022, 1, 3)},
                {'content': 'n1', 'timestamp': datetime.datetime(2022, 1, 1)}])
        finally:
            self.dataset.query('DROP VIEW notes_public')

    def test_item_apis(self):
        dataset = DataSet('sqlite:///:memory:')
        users = dataset['users']
        users.insert(username='charlie')
        self.assertEqual(list(users), [{'id': 1, 'username': 'charlie'}])

        users[2] = {'username': 'huey', 'color': 'white'}
        self.assertEqual(list(users), [
            {'id': 1, 'username': 'charlie', 'color': None},
            {'id': 2, 'username': 'huey', 'color': 'white'}])

        users[2] = {'username': 'huey-x', 'kind': 'cat'}
        self.assertEqual(list(users), [
            {'id': 1, 'username': 'charlie', 'color': None, 'kind': None},
            {'id': 2, 'username': 'huey-x', 'color': 'white', 'kind': 'cat'}])

        del users[2]
        self.assertEqual(list(users), [
            {'id': 1, 'username': 'charlie', 'color': None, 'kind': None}])

        users[1] = {'kind': 'person'}
        users[2] = {'username': 'zaizee'}
        users[2] = {'kind': 'cat'}
        self.assertEqual(list(users), [
            {'id': 1, 'username': 'charlie', 'color': None, 'kind': 'person'},
            {'id': 2, 'username': 'zaizee', 'color': None, 'kind': 'cat'}])

    def test_model_kwargs_preserved(self):
        dataset = DataSet('sqlite:///:memory:', bare_fields=True)
        users = dataset['users']
        users.insert(username='charlie')

        def assertBare():
            fields = users.model_class._meta.sorted_fields
            self.assertTrue(all(type(f) is BareField for f in fields))

        # Adding a column alters the table and refreshes the model cache.
        users.insert(username='huey', color='white')
        assertBare()
        dataset.update_cache()
        assertBare()

    def create_users(self, n=2):
        user = self.dataset['user']
        for i in range(min(n, len(self.names))):
            user.insert(username=self.names[i])

    def test_special_char_table(self):
        self.database.execute_sql('CREATE TABLE "hello!!world" ("data" TEXT);')
        self.database.execute_sql('INSERT INTO "hello!!world" VALUES (?)',
                                  ('test',))
        ds = DataSet('sqlite:///%s' % self.database.database)
        table = ds['hello!!world']
        model = table.model_class
        self.assertEqual(model._meta.table_name, 'hello!!world')

    def test_column_preservation(self):
        ds = DataSet('sqlite:///:memory:')
        books = ds['books']
        books.insert(book_id='BOOK1')
        books.insert(bookId='BOOK2')
        data = [(row['book_id'] or '', row['bookId'] or '') for row in books]
        self.assertEqual(sorted(data), [
            ('', 'BOOK2'),
            ('BOOK1', '')])

    def test_case_insensitive(self):
        db.execute_sql('CREATE TABLE "SomeTable" (data TEXT);')
        tables = sorted(self.dataset.tables)
        self.assertEqual(tables, ['SomeTable', 'category', 'note', 'user'])

        table = self.dataset['HueyMickey']
        self.assertEqual(table.model_class._meta.table_name, 'HueyMickey')
        tables = sorted(self.dataset.tables)
        self.assertEqual(
            tables,
            ['HueyMickey', 'SomeTable', 'category', 'note', 'user'])

        # Subsequent lookup succeeds.
        self.dataset['HueyMickey']

    def test_introspect(self):
        tables = sorted(self.dataset.tables)
        self.assertEqual(tables, ['category', 'note', 'user'])

        user = self.dataset['user']
        columns = sorted(user.columns)
        self.assertEqual(columns, ['username'])

        note = self.dataset['note']
        columns = sorted(note.columns)
        self.assertEqual(columns, ['content', 'data', 'id', 'status',
                                   'timestamp', 'user_id'])

        category = self.dataset['category']
        columns = sorted(category.columns)
        self.assertEqual(columns, ['id', 'name', 'parent_id'])

    def test_update_cache(self):
        self.assertEqual(sorted(self.dataset.tables),
                         ['category', 'note', 'user'])

        db.execute_sql('create table "foo" (id INTEGER, data TEXT)')
        Foo = self.dataset['foo']
        self.assertEqual(sorted(Foo.columns), ['data', 'id'])
        self.assertTrue('foo' in self.dataset._models)

        self.dataset._models['foo'].drop_table()
        self.dataset.update_cache()
        self.assertTrue('foo' not in self.database.get_tables())

        # This will create the table again.
        Foo = self.dataset['foo']
        self.assertTrue('foo' in self.database.get_tables())
        self.assertEqual(Foo.columns, ['id'])

    def assertQuery(self, query, expected, sort_key='id'):
        key = operator.itemgetter(sort_key)
        self.assertEqual(
            sorted(list(query), key=key),
            sorted(expected, key=key))

    def test_insert(self):
        self.create_users()
        user = self.dataset['user']

        expected = [
            {'username': 'charlie'},
            {'username': 'huey'}]
        self.assertQuery(user.all(), expected, 'username')

        user.insert(username='mickey', age=5)
        expected = [
            {'username': 'charlie', 'age': None},
            {'username': 'huey', 'age': None},
            {'username': 'mickey', 'age': 5}]
        self.assertQuery(user.all(), expected, 'username')

        query = user.find(username='charlie')
        expected = [{'username': 'charlie', 'age': None}]
        self.assertQuery(query, expected, 'username')

        self.assertEqual(
            user.find_one(username='mickey'),
            {'username': 'mickey', 'age': 5})

        self.assertTrue(user.find_one(username='xx') is None)

    def test_update(self):
        self.create_users()
        user = self.dataset['user']

        self.assertEqual(user.update(favorite_color='green'), 2)
        expected = [
            {'username': 'charlie', 'favorite_color': 'green'},
            {'username': 'huey', 'favorite_color': 'green'}]
        self.assertQuery(user.all(), expected, 'username')

        res = user.update(
            favorite_color='blue',
            username='huey',
            columns=['username'])
        self.assertEqual(res, 1)
        expected[1]['favorite_color'] = 'blue'
        self.assertQuery(user.all(), expected, 'username')

    def test_delete(self):
        self.create_users()
        user = self.dataset['user']
        self.assertEqual(user.delete(username='huey'), 1)
        self.assertEqual(list(user.all()), [{'username': 'charlie'}])

    def test_find(self):
        self.create_users(5)
        user = self.dataset['user']

        def assertUsernames(query, expected):
            self.assertEqual(
                sorted(row['username'] for row in query),
                sorted(expected))

        assertUsernames(user.all(), self.names)
        assertUsernames(user.find(), self.names)
        assertUsernames(user.find(username='charlie'), ['charlie'])
        assertUsernames(user.find(username='missing'), [])

        user.update(favorite_color='green')
        for username in ['zaizee', 'huey']:
            user.update(
                favorite_color='blue',
                username=username,
                columns=['username'])

        assertUsernames(
            user.find(favorite_color='green'),
            ['charlie', 'mickey', 'peewee'])
        assertUsernames(
            user.find(favorite_color='blue'),
            ['zaizee', 'huey'])
        assertUsernames(
            user.find(favorite_color='green', username='peewee'),
            ['peewee'])

        self.assertEqual(
            user.find_one(username='charlie'),
            {'username': 'charlie', 'favorite_color': 'green'})

    def test_magic_methods(self):
        self.create_users(5)
        user = self.dataset['user']

        # __len__()
        self.assertEqual(len(user), 5)

        # __iter__()
        users = sorted([u for u in user], key=operator.itemgetter('username'))
        self.assertEqual(users[0], {'username': 'charlie'})
        self.assertEqual(users[-1], {'username': 'zaizee'})

        # __contains__()
        self.assertTrue('user' in self.dataset)
        self.assertFalse('missing' in self.dataset)

    def test_foreign_keys(self):
        user = self.dataset['user']
        user.insert(username='charlie')

        note = self.dataset['note']
        for i in range(1, 4):
            note.insert(
                content='note %s' % i,
                timestamp=datetime.date(2014, 1, i),
                status=i,
                user_id='charlie',
                data=b'')

        notes = sorted(note.all(), key=operator.itemgetter('id'))
        self.assertEqual(notes[0], {
            'content': 'note 1',
            'data': b'',
            'id': 1,
            'status': 1,
            'timestamp': datetime.datetime(2014, 1, 1),
            'user_id': 'charlie'})
        self.assertEqual(notes[-1], {
            'content': 'note 3',
            'data': b'',
            'id': 3,
            'status': 3,
            'timestamp': datetime.datetime(2014, 1, 3),
            'user_id': 'charlie'})

        user.insert(username='mickey')
        note.update(user_id='mickey', id=3, columns=['id'])

        self.assertEqual(note.find(user_id='charlie').count(), 2)
        self.assertEqual(note.find(user_id='mickey').count(), 1)

        category = self.dataset['category']
        category.insert(name='c1')
        c1 = category.find_one(name='c1')
        self.assertEqual(c1, {'id': 1, 'name': 'c1', 'parent_id': None})

        category.insert(name='c2', parent_id=1)
        c2 = category.find_one(parent_id=1)
        self.assertEqual(c2, {'id': 2, 'name': 'c2', 'parent_id': 1})

        self.assertEqual(category.delete(parent_id=1), 1)
        self.assertEqual(list(category.all()), [c1])

    def test_transactions(self):
        user = self.dataset['user']
        with self.dataset.transaction() as txn:
            user.insert(username='u1')
            with self.dataset.transaction() as txn2:
                user.insert(username='u2')
                txn2.rollback()

            with self.dataset.transaction() as txn3:
                user.insert(username='u3')
                with self.dataset.transaction() as txn4:
                    user.insert(username='u4')
                txn3.rollback()

            with self.dataset.transaction() as txn5:
                user.insert(username='u5')
                with self.dataset.transaction() as txn6:
                    with self.dataset.transaction() as txn7:
                        user.insert(username='u6')
                        txn7.rollback()
                    user.insert(username='u7')

            user.insert(username='u8')

        self.assertQuery(user.all(), [
            {'username': 'u1'},
            {'username': 'u5'},
            {'username': 'u7'},
            {'username': 'u8'},
        ], 'username')

    def test_export(self):
        self.create_users()
        user = self.dataset['user']

        buf = StringIO()
        self.dataset.freeze(user.all(), 'json', file_obj=buf)
        self.assertEqual(buf.getvalue(), (
            '[{"username": "charlie"}, {"username": "huey"}]'))

        buf = StringIO()
        self.dataset.freeze(user.all(), 'csv', file_obj=buf)
        self.assertEqual(buf.getvalue().splitlines(), [
            'username',
            'charlie',
            'huey'])

    def test_freeze_thaw_nulls(self):
        self.dataset._database.execute_sql(
            'create table nt (id integer primary key, ts datetime, '
            'data blob, num integer, label text)')
        try:
            self.dataset.update_cache('nt')
            nt = self.dataset['nt']
            variants = (('json', {}),
                        ('json', {'iso8601_datetimes': True}),
                        ('json', {'base64_bytes': True}),
                        ('csv', {}),
                        ('csv', {'iso8601_datetimes': True}))
            for fmt, kwargs in variants:
                nt.insert(label='x')
                buf = StringIO()
                self.dataset.freeze(nt.all(), fmt, file_obj=buf, **kwargs)
                nt.delete()
                buf.seek(0)
                n = nt.thaw(format=fmt, file_obj=buf, **kwargs)
                self.assertEqual(n, 1)
                row = list(nt.all())[0]
                self.assertEqual(
                    (row['ts'], row['data'], row['num'], row['label']),
                    (None, None, None, 'x'), (fmt, kwargs))
                nt.delete()
        finally:
            self.dataset._database.execute_sql('drop table nt')

    def test_freeze_thaw_csv_windows_newlines(self):
        # On Windows, files opened in text mode translate "\n" to "\r\n"
        # unless newline='' is passed, which corrupts csv output ("\r\r\n"
        # line endings, i.e. blank rows in Excel). Simulate that platform.
        real_open = open
        def windows_open(file, mode='r', *args, **kwargs):
            if 'b' not in mode and kwargs.get('newline') is None:
                kwargs['newline'] = '\r\n' if 'w' in mode else None
            return real_open(file, mode, *args, **kwargs)

        user = self.dataset['user']
        user.insert(username='charlie')
        user.insert(username='huey\r\nzaizee')  # Multi-line value.
        filename = os.path.join(tempfile.mkdtemp(), 'users.csv')
        try:
            with mock.patch('builtins.open', windows_open):
                self.dataset.freeze(user.all(), 'csv', filename)
            with real_open(filename, 'rb') as fh:
                self.assertEqual(fh.read(), (
                    b'username\r\ncharlie\r\n"huey\r\nzaizee"\r\n'))

            user.delete()
            with mock.patch('builtins.open', windows_open):
                self.assertEqual(user.thaw(format='csv', filename=filename), 2)
            self.assertEqual(sorted(r['username'] for r in user.all()),
                             ['charlie', 'huey\r\nzaizee'])
        finally:
            shutil.rmtree(os.path.dirname(filename))

    def test_freeze_thaw_csv_utf8(self):
        self._test_freeze_thaw_utf8('csv')

    def test_freeze_thaw_json_utf8(self):
        self._test_freeze_thaw_utf8('json')

    def _test_freeze_thaw_utf8(self, fmt):
        username_bytes = b'\xd0\x92obby'  # Bobby with cyrillic "B".
        username_str = username_bytes.decode('utf8')
        u = User.create(username=username_str)

        # Freeze the data as a the given format.
        user = self.dataset['user']
        filename = tempfile.mktemp()  # Get a filename.
        self.dataset.freeze(user.all(), fmt, filename)

        # Clear out the table and reload.
        User.delete().execute()
        self.assertEqual(list(user.all()), [])

        # Thaw the frozen data.
        n = user.thaw(format=fmt, filename=filename)
        self.assertEqual(n, 1)
        self.assertEqual(list(user.all()), [{'username': username_str}])

    def test_freeze_thaw(self):
        user = self.dataset['user']
        user.insert(username='charlie')

        note = self.dataset['note']
        note_ts = datetime.datetime(2017, 1, 2, 3, 4, 5)
        note.insert(content='foo', timestamp=note_ts, user_id='charlie',
                    status=2, data=b'\xff\x00\xcc')

        buf = StringIO()
        self.dataset.freeze(note.all(), 'json', file_obj=buf)
        self.assertEqual(json.loads(buf.getvalue()), [{
            'id': 1,
            'user_id': 'charlie',
            'content': 'foo',
            'status': 2,
            'timestamp': '2017-01-02 03:04:05',
            'data': 'ff00cc'}])

        note.delete(id=1)
        self.assertEqual(list(note.all()), [])

        buf.seek(0)
        note.thaw(format='json', file_obj=buf)
        self.assertEqual(list(note.all()), [{
            'id': 1,
            'user_id': 'charlie',
            'content': 'foo',
            'status': 2,
            'timestamp': note_ts,
            'data': b'\xff\x00\xcc'}])

    @requires_models(Bin)
    def test_freeze_thaw_datatypes_json(self):
        Bin = self.dataset['bin']
        ts = datetime.datetime(2026, 1, 2, 3, 4, 5,
                               tzinfo=datetime.timezone.utc)

        Bin.insert(data=b'\xff\x00\xcc', ts=ts)

        buf = StringIO()
        self.dataset.freeze(Bin.all(), 'json', file_obj=buf)
        self.assertEqual(json.loads(buf.getvalue()), [{
            'id': 1,
            'data': 'ff00cc',
            'ts': '2026-01-02 03:04:05+00:00'}])

        Bin.delete(id=1)
        buf.seek(0)
        Bin.thaw(format='json', file_obj=buf)

        self.assertEqual(list(Bin.all()), [{
            'id': 1,
            'data': b'\xff\x00\xcc',
            'ts': ts}])

        buf = StringIO()
        self.dataset.freeze(Bin.all(), 'json', file_obj=buf,
                            iso8601_datetimes=True, base64_bytes=True)
        self.assertEqual(json.loads(buf.getvalue()), [{
            'id': 1,
            'data': '_wDM',
            'ts': '2026-01-02T03:04:05+00:00'}])

        Bin.delete(id=1)
        buf.seek(0)
        Bin.thaw(format='json', file_obj=buf, iso8601_datetimes=True,
                 base64_bytes=True)

        self.assertEqual(list(Bin.all()), [{
            'id': 1,
            'data': b'\xff\x00\xcc',
            'ts': ts}])

    @requires_models(Bin)
    def test_freeze_thaw_datatypes_csv(self):
        Bin = self.dataset['bin']
        ts = datetime.datetime(2026, 1, 2, 3, 4, 5,
                               tzinfo=datetime.timezone.utc)

        Bin.insert(data=b'\xff\x00\xcc', ts=ts)

        buf = StringIO()
        self.dataset.freeze(Bin.all(), 'csv', file_obj=buf)
        self.assertEqual(buf.getvalue().splitlines(), [
            'id,data,ts',
            '1,ff00cc,2026-01-02 03:04:05+00:00'])

        Bin.delete(id=1)
        buf.seek(0)
        Bin.thaw(format='csv', file_obj=buf)

        self.assertEqual(list(Bin.all()), [{
            'id': 1,
            'data': b'\xff\x00\xcc',
            'ts': ts}])

        buf = StringIO()
        self.dataset.freeze(Bin.all(), 'csv', file_obj=buf,
                            iso8601_datetimes=True, base64_bytes=True)
        self.assertEqual(buf.getvalue().splitlines(), [
            'id,data,ts',
            '1,_wDM,2026-01-02T03:04:05+00:00'])

        Bin.delete(id=1)
        buf.seek(0)
        Bin.thaw(format='csv', file_obj=buf, iso8601_datetimes=True,
                 base64_bytes=True)

        self.assertEqual(list(Bin.all()), [{
            'id': 1,
            'data': b'\xff\x00\xcc',
            'ts': ts}])

    def test_table_column_creation(self):
        table = self.dataset['people']
        table.insert(name='charlie')
        self.assertEqual(table.columns, ['id', 'name'])
        self.assertEqual(list(table.all()), [{'id': 1, 'name': 'charlie'}])

    def test_table_column_creation_field_col(self):
        table = self.dataset['people']
        table.insert(**{'First Name': 'charlie'})
        self.assertEqual(table.columns, ['id', 'First_Name'])
        self.assertEqual(list(table.all()), [{'id': 1, 'First_Name': 'charlie'}])

        table.insert(**{'First Name': 'huey'})
        self.assertEqual(table.columns, ['id', 'First_Name'])
        self.assertEqual(list(table.all().order_by(table.model_class.id)), [
            {'id': 1, 'First_Name': 'charlie'},
            {'id': 2, 'First_Name': 'huey'}])

    def test_import_json(self):
        table = self.dataset['people']
        table.insert(name='charlie')

        data = [
            {'name': 'zaizee', 'foo': 1},
            {'name': 'huey'},
            {'name': 'mickey', 'foo': 2},
            {'bar': None}]
        buf = StringIO()
        json.dump(data, buf)
        buf.seek(0)

        # All rows but the last will be inserted.
        count = self.dataset.thaw('people', 'json', file_obj=buf, strict=True)
        self.assertEqual(count, 3)

        names = [row['name'] for row in self.dataset['people'].all()]
        self.assertEqual(
            set(names),
            set(['charlie', 'huey', 'mickey', 'zaizee']))

        # The columns have not changed.
        self.assertEqual(table.columns, ['id', 'name'])

        # No rows are inserted because no column overlap between `user` and the
        # provided data.
        buf.seek(0)
        count = self.dataset.thaw('user', 'json', file_obj=buf, strict=True)
        self.assertEqual(count, 0)

        # Create a new table and load all data into it.
        table = self.dataset['more_people']

        # All rows and columns will be inserted.
        buf.seek(0)
        count = self.dataset.thaw('more_people', 'json', file_obj=buf)
        self.assertEqual(count, 4)

        self.assertEqual(
            set(table.columns),
            set(['id', 'name', 'bar', 'foo']))
        self.assertEqual(sorted(table.all(), key=lambda row: row['id']), [
            {'id': 1, 'name': 'zaizee', 'foo': 1, 'bar': None},
            {'id': 2, 'name': 'huey', 'foo': None, 'bar': None},
            {'id': 3, 'name': 'mickey', 'foo': 2, 'bar': None},
            {'id': 4, 'name': None, 'foo': None, 'bar': None},
        ])

    def test_import_csv_no_header(self):
        table = self.dataset['people']
        table.insert(name='charlie')
        buf = StringIO()
        writer = csv.writer(buf)
        writer.writerow(['10', 'nuggie'])
        buf.seek(0)
        count = self.dataset.thaw('people', 'csv', file_obj=buf, header=False)
        self.assertEqual(count, 1)
        row, = [r for r in self.dataset['people'].all() if r['id'] == 10]
        self.assertEqual(row['name'], 'nuggie')

    def test_import_csv_blank_lines(self):
        buf = StringIO('\nname,age\nhuey,1\n\nmickey,2\n\n')
        count = self.dataset.thaw('people', 'csv', file_obj=buf)
        self.assertEqual(count, 2)

    def test_self_referential_fk(self):
        self.dataset._database.execute_sql(
            'CREATE TABLE selfref ('
            'id INTEGER PRIMARY KEY, '
            'parent_id INTEGER REFERENCES selfref (id))')
        table = self.dataset['selfref']
        self.assertTrue('parent_id' in table.columns)

    def test_import_csv(self):
        table = self.dataset['people']
        table.insert(name='charlie')

        data = [
            ('zaizee', 1, None),
            ('huey', 2, 'foo'),
            ('mickey', 3, 'baze')]
        buf = StringIO()
        writer = csv.writer(buf)
        writer.writerow(['name', 'foo', 'bar'])
        writer.writerows(data)

        buf.seek(0)
        count = self.dataset.thaw('people', 'csv', file_obj=buf, strict=True)
        self.assertEqual(count, 3)

        names = [row['name'] for row in self.dataset['people'].all()]
        self.assertEqual(
            set(names),
            set(['charlie', 'huey', 'mickey', 'zaizee']))

        # The columns have not changed.
        self.assertEqual(table.columns, ['id', 'name'])

        # No rows are inserted because no column overlap between `user` and the
        # provided data.
        buf.seek(0)
        count = self.dataset.thaw('user', 'csv', file_obj=buf, strict=True)
        self.assertEqual(count, 0)

        # Create a new table and load all data into it.
        table = self.dataset['more_people']

        # All rows and columns will be inserted.
        buf.seek(0)
        count = self.dataset.thaw('more_people', 'csv', file_obj=buf)
        self.assertEqual(count, 3)

        self.assertEqual(
            set(table.columns),
            set(['id', 'name', 'bar', 'foo']))
        self.assertEqual(sorted(table.all(), key=lambda row: row['id']), [
            {'id': 1, 'name': 'zaizee', 'foo': '1', 'bar': ''},
            {'id': 2, 'name': 'huey', 'foo': '2', 'bar': 'foo'},
            {'id': 3, 'name': 'mickey', 'foo': '3', 'bar': 'baze'},
        ])

    def test_table_thaw(self):
        table = self.dataset['people']
        data = json.dumps([{'name': 'charlie'}, {'name': 'huey', 'color': 'white'}])
        self.assertEqual(table.thaw(file_obj=StringIO(data), format='json'), 2)
        self.assertEqual(list(table.all()), [
            {'id': 1, 'name': 'charlie', 'color': None},
            {'id': 2, 'name': 'huey', 'color': 'white'},
        ])

    def test_creating_tables(self):
        new_table = self.dataset['new_table']
        new_table.insert(data='foo')

        ref2 = self.dataset['new_table']
        self.assertEqual(list(ref2.all()), [{'id': 1, 'data': 'foo'}])


class FastDataSet(DataSet):
    # Keep password hashing cheap in tests.
    password_iterations = 1000


class TestDataSetUsers(BaseTestCase):
    def setUp(self):
        super(TestDataSetUsers, self).setUp()
        self.tmpdir = tempfile.mkdtemp()
        self.url = 'sqlite:///%s' % os.path.join(self.tmpdir, 'users.db')
        self.dataset = FastDataSet(self.url)

    def tearDown(self):
        self.dataset.close()
        shutil.rmtree(self.tmpdir)
        super(TestDataSetUsers, self).tearDown()

    def setup_users(self):
        self.dataset.create_user('alice', 'a-pw', ADMIN)
        self.dataset.login('alice', 'a-pw')
        self.dataset.create_user('bob', 'b-pw', MANAGER)
        self.dataset.create_user('carol', 'c-pw', WORKER)
        orders = self.dataset['orders']
        orders.insert(item='widget', qty=3)
        self.dataset.logout()

    def open_as(self, username, password):
        ds = FastDataSet(self.url)
        ds.login(username, password)
        return ds

    def test_no_users_means_open_access(self):
        self.assertFalse(self.dataset.access_control_enabled)
        self.assertIsNone(self.dataset.current_user)
        self.assertTrue(self.dataset.has_permission(READ))
        self.dataset['t'].insert(k='v')
        self.assertEqual(list(self.dataset['t']), [{'id': 1, 'k': 'v'}])
        self.assertEqual(self.dataset.tables, ['t'])
        with self.assertRaises(AuthenticationError):
            self.dataset.login('alice', 'a-pw')

    def test_bootstrap(self):
        # The first user must be an admin.
        with self.assertRaises(ValueError):
            self.dataset.create_user('bob', 'b-pw', MANAGER)
        self.assertFalse(self.dataset.access_control_enabled)
        self.assertEqual(self.dataset.tables, [])

        user = self.dataset.create_user('alice', 'a-pw', ADMIN)
        self.assertEqual(user, DataSetUser('alice', ADMIN))
        self.assertTrue(self.dataset.access_control_enabled)

        # Creating the first user does not log in.
        self.assertIsNone(self.dataset.current_user)
        with self.assertRaises(PermissionDenied):
            self.dataset.create_user('bob', 'b-pw', MANAGER)
        with self.assertRaises(PermissionDenied):
            self.dataset['orders']

        # Users table is hidden and reserved.
        self.assertEqual(self.dataset.tables, [])
        self.dataset.login('alice', 'a-pw')
        with self.assertRaises(PermissionDenied):
            self.dataset['_dataset_user']

    def test_login_logout(self):
        self.setup_users()
        with self.assertRaises(AuthenticationError):
            self.dataset.login('alice', 'wrong')
        with self.assertRaises(AuthenticationError):
            self.dataset.login('nobody', 'a-pw')
        self.assertIsNone(self.dataset.current_user)

        user = self.dataset.login('carol', 'c-pw')
        self.assertEqual(user, DataSetUser('carol', WORKER))
        self.assertEqual(self.dataset.current_user, user)
        self.assertEqual(len(self.dataset['orders']), 1)

        self.dataset.logout()
        self.assertIsNone(self.dataset.current_user)
        with self.assertRaises(PermissionDenied):
            self.dataset['orders']

    def test_access_control_persists(self):
        self.setup_users()
        # A new DataSet on the same database enforces access control.
        ds = FastDataSet(self.url)
        try:
            self.assertTrue(ds.access_control_enabled)
            with self.assertRaises(PermissionDenied):
                ds['orders']
            with self.assertRaises(PermissionDenied):
                ds.freeze(None, 'json', file_obj=StringIO())
            with self.assertRaises(PermissionDenied):
                ds.query('select 1')
            ds.login('carol', 'c-pw')
            self.assertEqual(ds['orders'].find_one(item='widget')['qty'], 3)
        finally:
            ds.close()

        # Passwords are not stored in plain-text.
        curs = self.dataset._database.execute_sql(
            'select password from _dataset_user')
        for password, in curs.fetchall():
            self.assertTrue(password.startswith('pbkdf2_sha256$'))
            self.assertFalse(password.endswith('-pw'))

    def _check_permissions(self, ds, expected):
        def attempt(fn):
            try:
                fn()
            except PermissionDenied:
                return False
            return True

        orders = ds['orders']
        actual = {
            'read': attempt(lambda: list(orders)),
            'get': attempt(lambda: orders[1]),
            'export': attempt(lambda: orders.freeze(
                'json', file_obj=StringIO())),
            'write': attempt(lambda: orders.insert(item='gadget', qty=1)),
            'update': attempt(lambda: orders.update(
                item='gadget', qty=2, columns=['item'])),
            'new_column': attempt(lambda: orders.insert(color='red')),
            'index': attempt(lambda: orders.create_index(['item'])),
            'import': attempt(lambda: orders.thaw(
                'json', file_obj=StringIO('[{"item": "x", "qty": 1}]'))),
            'delete': attempt(lambda: orders.delete(item='gadget')),
            'new_table': attempt(lambda: ds['invoices']),
            'query': attempt(lambda: ds.query('select 1')),
            'users': attempt(lambda: ds.users()),
        }
        self.assertEqual(actual, expected)

    def test_admin_permissions(self):
        self.setup_users()
        ds = self.open_as('alice', 'a-pw')
        self._check_permissions(ds, dict.fromkeys((
            'read', 'get', 'export', 'write', 'update', 'new_column', 'index',
            'import', 'delete', 'new_table', 'query', 'users'), True))
        ds.close()

    def test_manager_permissions(self):
        self.setup_users()
        ds = self.open_as('bob', 'b-pw')
        self._check_permissions(ds, {
            'read': True, 'get': True, 'export': True, 'write': True,
            'update': True, 'new_column': False, 'index': False,
            'import': True, 'delete': True, 'new_table': False,
            'query': False, 'users': False})
        ds.close()

    def test_worker_permissions(self):
        self.setup_users()
        ds = self.open_as('carol', 'c-pw')
        self._check_permissions(ds, {
            'read': True, 'get': True, 'export': True, 'write': True,
            'update': True, 'new_column': False, 'index': False,
            'import': False, 'delete': False, 'new_table': False,
            'query': False, 'users': False})

        # Denied operations leave the data untouched.
        self.assertEqual(sorted(r['item'] for r in ds['orders']),
                         ['gadget', 'widget'])
        self.assertEqual(sorted(ds['orders'].columns),
                         ['id', 'item', 'qty'])
        ds.close()

    def test_manage_users(self):
        self.setup_users()
        ds = self.dataset
        ds.login('alice', 'a-pw')
        self.assertEqual(ds.users(), [
            DataSetUser('alice', ADMIN),
            DataSetUser('bob', MANAGER),
            DataSetUser('carol', WORKER)])

        with self.assertRaises(ValueError):
            ds.create_user('bob', 'x', WORKER)  # Duplicate.
        with self.assertRaises(ValueError):
            ds.create_user('dave', 'x', 'superuser')  # Unknown role.
        with self.assertRaises(ValueError):
            ds.create_user('dave', '', WORKER)  # Empty password.
        with self.assertRaises(ValueError):
            ds.set_role('nobody', WORKER)

        # The last admin cannot be demoted or deleted.
        with self.assertRaises(ValueError):
            ds.set_role('alice', WORKER)
        with self.assertRaises(ValueError):
            ds.delete_user('alice')

        ds.set_role('carol', MANAGER)
        ds.set_password('bob', 'new-b-pw')
        ds.delete_user('bob')
        self.assertEqual(ds.users(), [
            DataSetUser('alice', ADMIN),
            DataSetUser('carol', MANAGER)])
        with self.assertRaises(AuthenticationError):
            FastDataSet(self.url).login('bob', 'new-b-pw')

        # Once there is another admin, alice can step down - her session
        # reflects the new role immediately.
        ds.set_role('carol', ADMIN)
        ds.set_role('alice', WORKER)
        self.assertEqual(ds.current_user, DataSetUser('alice', WORKER))
        with self.assertRaises(PermissionDenied):
            ds.users()

        # Users may change their own password, but nobody else's.
        ds.set_password('alice', 'new-a-pw')
        with self.assertRaises(PermissionDenied):
            ds.set_password('carol', 'hacked')
        ds.logout()
        ds.login('alice', 'new-a-pw')

        # Deleting the current user logs them out.
        ds.logout()
        ds.login('carol', 'c-pw')
        ds.delete_user('alice')
        ds.create_user('dave', 'd-pw', ADMIN)
        ds.delete_user('carol')
        self.assertIsNone(ds.current_user)

    def test_custom_roles(self):
        class AuditDataSet(FastDataSet):
            role_permissions = dict(FastDataSet.role_permissions,
                                    auditor=frozenset((READ,)))

        ds = AuditDataSet(self.url)
        try:
            ds.create_user('alice', 'a-pw', ADMIN)
            ds.login('alice', 'a-pw')
            ds['orders'].insert(item='widget')
            ds.create_user('eve', 'e-pw', 'auditor')
            ds.login('eve', 'e-pw')
            self.assertEqual(len(ds['orders']), 1)
            with self.assertRaises(PermissionDenied):
                ds['orders'].freeze('json', file_obj=StringIO())
            with self.assertRaises(PermissionDenied):
                ds['orders'].insert(item='gadget')
        finally:
            ds.close()

    def test_custom_users_table(self):
        ds = FastDataSet(self.url, users_table='app_users')
        try:
            ds.create_user('alice', 'a-pw', ADMIN)
            self.assertIn('app_users', ds._database.get_tables())
            self.assertEqual(ds.tables, [])
        finally:
            ds.close()
        ds = FastDataSet(self.url, users_table='app_users')
        self.assertTrue(ds.access_control_enabled)
        ds.close()


class TestRecycleBin(BaseTestCase):
    def setUp(self):
        super(TestRecycleBin, self).setUp()
        self.tmpdir = tempfile.mkdtemp()
        self.path = os.path.join(self.tmpdir, 'data.db')
        self.bin_path = os.path.join(self.tmpdir, 'data_recycle_bin.db')
        self.url = 'sqlite:///%s' % self.path
        self.dataset = FastDataSet(self.url)

    def tearDown(self):
        self.dataset.close()
        shutil.rmtree(self.tmpdir)
        super(TestRecycleBin, self).tearDown()

    def reopen(self, **kwargs):
        self.dataset.close()
        self.dataset = FastDataSet(self.url, **kwargs)
        return self.dataset

    def create_items(self):
        self.dataset.query(
            'CREATE TABLE items (id INTEGER PRIMARY KEY, '
            'name TEXT NOT NULL DEFAULT \'x\', price DECIMAL(10, 2), '
            'ts DATETIME, dt DATE, data BLOB, qty INTEGER CHECK (qty >= 0))')
        self.dataset.query('CREATE INDEX items_name ON items (name)')
        self.dataset.update_cache('items')
        items = self.dataset['items']
        items.insert(name='widget', price=Decimal('9.99'), qty=3,
                     ts=datetime.datetime(2024, 5, 6, 7, 8, 9, 123456),
                     dt=datetime.date(2024, 1, 2), data=b'\x00\xff\x10')
        items.insert(name='gadget', qty=5)
        items.insert(name='gizmo', qty=0)
        return items

    def all_rows(self, table):
        return sorted(self.dataset[table].all(), key=lambda r: r['id'])

    def schema(self, table):
        return self.dataset._database.execute_sql(
            'SELECT type, name, sql FROM sqlite_master WHERE tbl_name = ? '
            'ORDER BY name', (table,)).fetchall()

    def test_default_location(self):
        items = self.create_items()
        # The recycle bin file is only created when something is deleted.
        self.assertFalse(os.path.exists(self.bin_path))
        items.delete(name='gizmo')
        self.assertTrue(os.path.exists(self.bin_path))
        self.assertEqual(self.dataset.recycle_bin.database.database,
                         self.bin_path)
        # Nothing recycle-bin related is stored in the main database.
        self.assertEqual(self.dataset._database.get_tables(), ['items'])

        # In-memory databases get an in-memory recycle bin.
        ds = DataSet('sqlite:///:memory:')
        self.assertEqual(ds.recycle_bin.database.database, ':memory:')
        ds['t'].insert(k='v')
        ds['t'].delete()
        self.assertEqual(len(ds.recycle_bin.items()), 1)
        ds.close()

    def test_delete_rows_and_restore(self):
        items = self.create_items()
        original = self.all_rows('items')

        self.assertEqual(items.delete(name='widget'), 1)
        del items[2]
        self.assertEqual([r['name'] for r in items], ['gizmo'])

        bin_items = self.dataset.recycle_bin.items()
        self.assertEqual([(i.kind, i.table, i.rows, i.deleted_by)
                          for i in bin_items],
                         [('rows', 'items', 1, None)] * 2)
        second, first = bin_items  # Most recent first.
        self.assertEqual(first.expires_at - first.deleted_at,
                         datetime.timedelta(days=30))

        # Deleted data can be inspected, with its original types.
        self.assertEqual(self.dataset.recycle_bin.rows(first.id),
                         [original[0]])
        self.assertEqual(self.dataset.recycle_bin.rows(second.id),
                         [original[1]])

        self.assertEqual(self.dataset.restore(first.id), 1)
        self.assertEqual(self.dataset.restore(second.id), 1)
        self.assertEqual(self.all_rows('items'), original)
        self.assertEqual(self.dataset.recycle_bin.items(), [])
        with self.assertRaises(ValueError):
            self.dataset.restore(first.id)

        # Deleting all rows is also recoverable.
        self.assertEqual(items.delete(), 3)
        self.assertEqual(len(items), 0)
        item, = self.dataset.recycle_bin.items()
        self.assertEqual(self.dataset.restore(item.id), 3)
        self.assertEqual(self.all_rows('items'), original)

        # Deleting nothing does not create an item.
        self.assertEqual(items.delete(name='nope'), 0)
        self.assertEqual(self.dataset.recycle_bin.items(), [])

    def test_all_datatypes(self):
        table = self.dataset['typed']
        u = uuid.uuid4()
        row = {'id': 1, 'u': u, 't': datetime.time(1, 2, 3),
               'f': 1.5, 'b': True, 'n': None, 's': 'h\u00e9llo'}
        table.insert(**row)
        self.dataset.update_cache('typed')
        table.delete()
        item, = self.dataset.recycle_bin.items()
        stored, = self.dataset.recycle_bin.rows(item.id)
        self.assertEqual(stored['u'], str(u))  # DataSet stores UUIDs as text.
        self.assertEqual(stored['s'], 'h\u00e9llo')
        self.dataset.restore(item.id)
        self.assertEqual(list(self.dataset['typed'].all()), [stored])

    def test_item_ids_not_reused(self):
        items = self.create_items()
        items.delete(name='gizmo')
        first, = self.dataset.recycle_bin.items()
        self.dataset.restore(first.id)
        items.delete(name='gizmo')
        second, = self.dataset.recycle_bin.items()
        self.assertNotEqual(first.id, second.id)

    def test_drop_table_and_restore(self):
        items = self.create_items()
        original = self.all_rows('items')
        schema = self.schema('items')

        item_id = self.dataset.drop_table('items')
        self.assertEqual(self.dataset.tables, [])
        self.assertEqual(self.schema('items'), [])
        item = self.dataset.recycle_bin.get(item_id)
        self.assertEqual((item.kind, item.table, item.rows),
                         ('table', 'items', 3))

        self.assertEqual(self.dataset.restore(item_id), 3)
        self.assertEqual(self.dataset.tables, ['items'])
        # Schema (defaults, CHECK constraint, index) is restored exactly.
        self.assertEqual(self.schema('items'), schema)
        self.assertEqual(self.all_rows('items'), original)
        with self.assertRaises(IntegrityError):
            self.dataset['items'].insert(name='bad', qty=-1)
        self.assertEqual(self.dataset.recycle_bin.items(), [])

        with self.assertRaises(ValueError):
            self.dataset.drop_table('missing')

    def test_restore_table_name_taken(self):
        self.create_items()
        item_id = self.dataset.drop_table('items')
        self.dataset['items'].insert(name='new')
        with self.assertRaises(RestoreError):
            self.dataset.restore(item_id)
        # Item stays in the recycle bin.
        self.assertEqual(self.dataset.recycle_bin.get(item_id).rows, 3)

    def test_restore_rows_conflict_is_atomic(self):
        items = self.create_items()
        items.delete(name='widget')
        items.delete(name='gadget')
        widget_item, gadget_item = sorted(
            self.dataset.recycle_bin.items(), key=lambda i: i.id)
        items.delete()  # Delete gizmo too.
        all_item = self.dataset.recycle_bin.items()[0]

        # Re-use gadget's primary key, then restore everything at once.
        self.dataset['items'].insert(id=2, name='other')
        self.dataset.restore(widget_item.id)
        with self.assertRaises(RestoreError):
            self.dataset.restore(gadget_item.id)
        self.dataset.restore(all_item.id)  # gizmo: no conflict.
        self.assertEqual([r['name'] for r in self.all_rows('items')],
                         ['widget', 'other', 'gizmo'])
        # Failed restore: still in the bin, nothing partially restored.
        self.assertEqual([i.id for i in self.dataset.recycle_bin.items()],
                         [gadget_item.id])

        # Multi-row restore where one row conflicts: none are restored.
        items.delete()
        multi = self.dataset.recycle_bin.items()[0]
        self.dataset['items'].insert(id=3, name='conflict')
        with self.assertRaises(RestoreError):
            self.dataset.restore(multi.id)
        self.assertEqual([r['name'] for r in self.all_rows('items')],
                         ['conflict'])

    def test_restore_rows_after_table_dropped(self):
        items = self.create_items()
        items.delete(name='gizmo')
        rows_item = self.dataset.recycle_bin.items()[0]
        table_item = self.dataset.drop_table('items')
        with self.assertRaises(RestoreError):
            self.dataset.restore(rows_item.id)
        self.dataset.restore(table_item)
        self.dataset.restore(rows_item.id)
        self.assertEqual(len(self.dataset['items']), 3)

    def test_table_without_primary_key(self):
        self.dataset.query('CREATE TABLE nopk (a TEXT, b INTEGER)')
        self.dataset.update_cache('nopk')
        nopk = self.dataset['nopk']
        for i in range(3):
            nopk.insert(a='v%s' % i, b=i)
        self.assertEqual(nopk.delete(b=1), 1)
        item, = self.dataset.recycle_bin.items()
        self.assertEqual(self.dataset.recycle_bin.rows(item.id),
                         [{'a': 'v1', 'b': 1}])
        self.dataset.restore(item.id)
        self.assertEqual(sorted(r['b'] for r in nopk), [0, 1, 2])

    def test_persists_across_sessions(self):
        items = self.create_items()
        items.delete(name='gizmo')
        item_id = self.dataset.drop_table('items')
        ds = self.reopen()
        self.assertEqual([i.kind for i in ds.recycle_bin.items()],
                         ['table', 'rows'])
        ds.restore(item_id)
        self.assertEqual(len(ds['items']), 2)

    def test_expiry(self):
        items = self.create_items()
        start = datetime.datetime(2025, 1, 1, 12, 0, 0)
        now = mock.patch.object(RecycleBin, '_now')

        with now as mock_now:
            mock_now.return_value = start
            items.delete(name='widget')
            mock_now.return_value = start + datetime.timedelta(days=10)
            items.delete(name='gadget')

            # Day 29: nothing has expired.
            mock_now.return_value = start + datetime.timedelta(days=29)
            ds = self.reopen()
            self.assertEqual(len(ds.recycle_bin.items()), 2)

            # Day 31: the first item is purged when the DataSet is opened.
            mock_now.return_value = start + datetime.timedelta(days=31)
            ds = self.reopen()
            item, = ds.recycle_bin.items()
            self.assertEqual(ds.recycle_bin.rows(item.id)[0]['name'],
                             'gadget')
            self.assertEqual(item.expires_at,
                             start + datetime.timedelta(days=40))

            # Day 41: expired items are also purged after a delete.
            mock_now.return_value = start + datetime.timedelta(days=41)
            ds['items'].delete(name='gizmo')
            self.assertEqual([i.rows for i in ds.recycle_bin.items()], [1])
            self.assertEqual(ds.recycle_bin.Row.select().count(), 1)

            # Custom retention period.
            ds = self.reopen(recycle_days=7)
            item, = ds.recycle_bin.items()
            self.assertEqual(item.expires_at - item.deleted_at,
                             datetime.timedelta(days=7))
            mock_now.return_value = start + datetime.timedelta(days=49)
            self.assertEqual(ds.recycle_bin.purge_expired(), 1)
            self.assertEqual(ds.recycle_bin.items(), [])

    def test_purge_and_empty(self):
        items = self.create_items()
        items.delete(name='widget')
        items.delete(name='gadget')
        latest = self.dataset.recycle_bin.items()[0]
        self.dataset.recycle_bin.purge(latest.id)
        self.assertEqual(len(self.dataset.recycle_bin.items()), 1)
        with self.assertRaises(ValueError):
            self.dataset.recycle_bin.purge(latest.id)
        self.dataset.drop_table('items')
        self.assertEqual(self.dataset.recycle_bin.empty(), 2)
        self.assertEqual(self.dataset.recycle_bin.items(), [])
        self.assertEqual(self.dataset.recycle_bin.Row.select().count(), 0)

    def test_disabled(self):
        self.dataset.close()
        self.dataset = FastDataSet(self.url, recycle_bin=False)
        self.assertIsNone(self.dataset.recycle_bin)
        items = self.create_items()
        items.delete(name='gizmo')
        self.dataset.drop_table('items')
        self.assertFalse(os.path.exists(self.bin_path))
        with self.assertRaises(ValueError):
            self.dataset.restore(1)

    def test_custom_location(self):
        other = os.path.join(self.tmpdir, 'trash', 'bin.db')
        os.mkdir(os.path.dirname(other))
        ds = self.reopen(recycle_bin='sqlite:///%s' % other)
        ds['t'].insert(k='v')
        ds['t'].delete()
        self.assertTrue(os.path.exists(other))
        self.assertFalse(os.path.exists(self.bin_path))

        # A Database instance -- even the main database itself.
        ds.close()
        ds = self.dataset = FastDataSet(self.url)
        ds.close()
        ds = self.dataset = FastDataSet(self.url,
                                        recycle_bin=SqliteDatabase(self.path))
        ds.close()
        db = SqliteDatabase(self.path)
        ds = self.dataset = FastDataSet(db, recycle_bin=db)
        ds['t'].insert(k='v')
        ds['t'].delete()
        self.assertEqual(ds.tables, ['t'])  # Recycle bin tables are hidden.
        self.assertIn('_recycle_bin_item', db.get_tables())
        with self.assertRaises(PermissionDenied):
            ds['_recycle_bin_item']
        with self.assertRaises(PermissionDenied):
            ds.drop_table('_recycle_bin_row')
        self.assertEqual(ds.recycle_bin.rows(ds.recycle_bin.items()[0].id),
                         [{'id': 1, 'k': 'v'}])

    def test_hard_delete_rows(self):
        items = self.create_items()
        self.assertEqual(items.hard_delete(name='widget'), 1)
        self.assertEqual([r['name'] for r in items], ['gadget', 'gizmo'])
        # Nothing was stored, so the recycle bin file was not even created.
        self.assertFalse(os.path.exists(self.bin_path))
        self.assertEqual(self.dataset.recycle_bin.items(), [])

        # Hard delete everything.
        self.assertEqual(items.hard_delete(), 2)
        self.assertEqual(len(items), 0)
        self.assertEqual(self.dataset.recycle_bin.items(), [])

    def test_soft_delete_rows(self):
        items = self.create_items()
        # soft_delete(), delete() and "del" all go to the recycle bin.
        self.assertEqual(items.soft_delete(name='widget'), 1)
        self.assertEqual(items.delete(name='gadget'), 1)
        del items[3]
        self.assertEqual(len(items), 0)
        bin_items = self.dataset.recycle_bin.items()
        self.assertEqual(len(bin_items), 3)
        for item in bin_items:
            self.dataset.restore(item.id)
        self.assertEqual(len(items), 3)

    def test_hard_drop_table(self):
        self.create_items()
        items_id = self.dataset.drop_table('items', hard=True)
        self.assertIsNone(items_id)
        self.assertEqual(self.dataset.tables, [])
        self.assertEqual(self.dataset.recycle_bin.items(), [])
        self.assertFalse(os.path.exists(self.bin_path))

        # Soft drop (the default) is recoverable.
        self.dataset['t'].insert(k='v')
        item_id = self.dataset.drop_table('t', hard=False)
        self.assertEqual(self.dataset.recycle_bin.get(item_id).kind, 'table')

    def test_recycle_bin_disabled_soft_delete(self):
        ds = self.reopen(recycle_bin=False)
        items = self.create_items()
        # Soft delete must never silently become permanent.
        with self.assertRaises(ValueError):
            items.soft_delete(name='widget')
        self.assertEqual(len(items), 3)
        # delete() is permanent when the recycle bin is disabled.
        self.assertEqual(items.delete(name='widget'), 1)
        self.assertEqual(items.hard_delete(name='gadget'), 1)
        self.assertIsNone(ds.drop_table('items'))
        self.assertFalse(os.path.exists(self.bin_path))

    def test_recycle_bin_file_shrinks(self):
        table = self.dataset['docs']
        with self.dataset.transaction():
            for i in range(500):
                table.insert(body='x' * 1000)
        table.delete()
        full = os.path.getsize(self.bin_path)
        self.assertGreater(full, 500 * 1000)
        self.dataset.recycle_bin.empty()
        self.assertLess(os.path.getsize(self.bin_path), full / 10)

        # The main database is never modified.
        self.assertEqual(self.dataset.query(
            'PRAGMA auto_vacuum').fetchone()[0], 0)

    def test_existing_recycle_bin_file_converted(self):
        # Recycle bin file created without auto_vacuum (older version).
        self.dataset.close()
        db = SqliteDatabase(self.bin_path)
        db.execute_sql('CREATE TABLE filler (data TEXT)')
        for i in range(500):
            db.execute_sql('INSERT INTO filler VALUES (?)', ('x' * 1000,))
        db.execute_sql('DELETE FROM filler')
        db.close()
        before = os.path.getsize(self.bin_path)
        self.assertGreater(before, 500 * 1000)

        ds = self.dataset = FastDataSet(self.url)
        ds['t'].insert(k='v')
        ds['t'].delete()
        self.assertEqual(ds.recycle_bin.database.execute_sql(
            'PRAGMA auto_vacuum').fetchone()[0], 1)
        self.assertLess(os.path.getsize(self.bin_path), before / 10)
        self.assertEqual(len(ds.recycle_bin.items()), 1)

    def test_hard_delete_permission_custom_role(self):
        # A role that may change the schema and delete, but only softly.
        from playhouse.dataset import DELETE, READ, RESTORE, SCHEMA, WRITE
        class CustomDataSet(FastDataSet):
            role_permissions = dict(
                FastDataSet.role_permissions,
                architect=frozenset((READ, WRITE, DELETE, SCHEMA, RESTORE)))
        self.dataset.close()
        ds = self.dataset = CustomDataSet(self.url)
        ds.create_user('alice', 'a-pw', ADMIN)
        ds.login('alice', 'a-pw')
        ds.create_user('dave', 'd-pw', 'architect')
        ds.login('dave', 'd-pw')
        ds['t'].insert(k='v')
        with self.assertRaises(PermissionDenied):
            ds.drop_table('t', hard=True)
        with self.assertRaises(PermissionDenied):
            ds['t'].hard_delete()
        self.assertEqual(ds.tables, ['t'])
        item_id = ds.drop_table('t')  # Soft drop is allowed.
        self.assertEqual(ds.restore(item_id), 1)

    def test_context_manager_closes_both_databases(self):
        self.dataset.close()
        with FastDataSet(self.url) as ds:
            ds['t'].insert(k='v')
            ds['t'].delete()
            self.assertFalse(ds.recycle_bin.database.is_closed())
        self.assertTrue(ds._database.is_closed())
        self.assertTrue(ds.recycle_bin.database.is_closed())

    def test_failures_never_lose_data(self):
        items = self.create_items()
        original = self.all_rows('items')

        # Storing in the recycle bin fails: nothing is deleted.
        for method in ('create_item', 'add_rows'):
            with mock.patch.object(RecycleBin, method,
                                   side_effect=OperationalError('disk full')):
                with self.assertRaises(OperationalError):
                    items.delete(name='widget')
                with self.assertRaises(OperationalError):
                    items.delete()
                with self.assertRaises(OperationalError):
                    self.dataset.drop_table('items')
            self.assertEqual(self.all_rows('items'), original)
            self.assertEqual(self.dataset.recycle_bin.items(), [])

        # Storing fails part-way through a multi-chunk delete: the whole
        # delete is rolled back and the partial copy is discarded.
        real_add_rows = RecycleBin.add_rows
        calls = []
        def fail_on_second_chunk(self, item_id, rows):
            calls.append(len(rows))
            if len(calls) == 2:
                raise OperationalError('disk full')
            return real_add_rows(self, item_id, rows)
        with mock.patch('playhouse.dataset.DEFAULT_CHUNK_SIZE', 2):
            with mock.patch.object(RecycleBin, 'add_rows',
                                   fail_on_second_chunk):
                with self.assertRaises(OperationalError):
                    items.delete()
        self.assertEqual(calls, [2, 1])
        self.assertEqual(self.all_rows('items'), original)
        self.assertEqual(self.dataset.recycle_bin.items(), [])

        # Deleting fails after the copy was stored: the copy is discarded,
        # so the recycle bin does not contain data that still exists.
        with mock.patch.object(Model, 'drop_table',
                               side_effect=OperationalError('locked')):
            with self.assertRaises(OperationalError):
                self.dataset.drop_table('items')
        original_execute = ModelDelete.execute
        def failing_execute(query, *args, **kwargs):
            # Only fail deletes on the "items" table, not in the recycle bin.
            if query.model._meta.table_name == 'items':
                raise OperationalError('locked')
            return original_execute(query, *args, **kwargs)
        with mock.patch.object(ModelDelete, 'execute', failing_execute):
            with self.assertRaises(OperationalError):
                items.delete(name='widget')

        # Even if the clean-up fails too, the original error is raised and
        # no data is lost (the recycle bin keeps a harmless extra copy).
        with mock.patch.object(ModelDelete, 'execute',
                               side_effect=OperationalError('locked')):
            with self.assertRaises(OperationalError) as ctx:
                items.delete(name='widget')
            self.assertEqual(str(ctx.exception), 'locked')
        self.assertEqual(self.all_rows('items'), original)
        leftover, = self.dataset.recycle_bin.items()
        self.dataset.recycle_bin.purge(leftover.id)
        self.assertEqual(self.all_rows('items'), original)
        self.assertEqual(self.dataset.recycle_bin.items(), [])

    def test_permissions(self):
        ds = self.dataset
        ds.create_user('alice', 'a-pw', ADMIN)
        ds.login('alice', 'a-pw')
        ds.create_user('bob', 'b-pw', MANAGER)
        ds.create_user('carol', 'c-pw', WORKER)
        self.create_items()
        ds['other'].insert(k='v')
        table_item = ds.drop_table('other')

        # Worker: cannot delete, view or restore.
        ds.login('carol', 'c-pw')
        with self.assertRaises(PermissionDenied):
            ds['items'].delete(name='gizmo')
        with self.assertRaises(PermissionDenied):
            ds['items'].soft_delete(name='gizmo')
        with self.assertRaises(PermissionDenied):
            ds['items'].hard_delete(name='gizmo')
        with self.assertRaises(PermissionDenied):
            ds.recycle_bin.items()
        with self.assertRaises(PermissionDenied):
            ds.restore(table_item)

        # Manager: can delete rows, view and restore rows, but cannot drop
        # or restore tables, or purge.
        ds.login('bob', 'b-pw')
        ds['items'].delete(name='gizmo')
        rows_item = ds.recycle_bin.items()[0]
        self.assertEqual((rows_item.kind, rows_item.deleted_by),
                         ('rows', 'bob'))
        self.assertEqual(ds.recycle_bin.get(table_item).deleted_by, 'alice')
        with self.assertRaises(PermissionDenied):
            ds.drop_table('items')
        with self.assertRaises(PermissionDenied):
            ds.restore(table_item)
        with self.assertRaises(PermissionDenied):
            ds.recycle_bin.purge(rows_item.id)
        # Managers can only soft delete: hard delete is permanent.
        with self.assertRaises(PermissionDenied):
            ds['items'].hard_delete(name='widget')
        self.assertEqual(len(ds['items']), 2)
        with self.assertRaises(PermissionDenied):
            ds.recycle_bin.empty()
        self.assertEqual(ds.restore(rows_item.id), 1)

        # Not logged in: no access.
        ds.logout()
        with self.assertRaises(PermissionDenied):
            ds.recycle_bin.items()

        # Admin: everything.
        ds.login('alice', 'a-pw')
        self.assertEqual(ds.restore(table_item), 1)
        ds['other'].insert(k='w')
        self.assertEqual(ds['other'].hard_delete(k='w'), 1)
        ds['scratch'].insert(k='v')
        self.assertIsNone(ds.drop_table('scratch', hard=True))
        ds['items'].delete(name='gizmo')
        self.assertEqual(ds.recycle_bin.empty(), 1)

        # Expired items are purged regardless of who is logged in.
        ds.logout()
        ds.login('carol', 'c-pw')
        ds.recycle_bin.purge_expired()


class TestDeleteEdgeCases(BaseTestCase):
    """Edge cases for soft delete, hard delete, drop_table and restore."""
    def setUp(self):
        super(TestDeleteEdgeCases, self).setUp()
        self.tmpdir = tempfile.mkdtemp()
        self.url = 'sqlite:///%s' % os.path.join(self.tmpdir, 'data.db')
        self.bin_path = os.path.join(self.tmpdir, 'data_recycle_bin.db')
        self.db = FastDataSet(self.url)
        # Explicit schema, so the column order is predictable.
        self.db.query('CREATE TABLE orders (id INTEGER PRIMARY KEY, '
                      'item TEXT, qty INTEGER)')
        self.orders = self.db['orders']
        self.orders.insert(item='widget', qty=3)
        self.orders.insert(item='Widget', qty=4)
        self.orders.insert(item='gadget', qty=None)

    def tearDown(self):
        self.db.close()
        shutil.rmtree(self.tmpdir)
        super(TestDeleteEdgeCases, self).tearDown()

    def items(self, table='orders'):
        return sorted(r['item'] for r in self.db[table])

    def bin_items(self):
        return self.db.recycle_bin.items()

    # -- Data not present ----------------------------------------------------

    def test_no_matching_rows(self):
        for delete in (self.orders.delete, self.orders.soft_delete,
                       self.orders.hard_delete):
            self.assertEqual(delete(item='nope'), 0)
            self.assertEqual(delete(item='widget', qty=99), 0)
        self.assertEqual(self.items(), ['Widget', 'gadget', 'widget'])
        # Nothing was deleted, so nothing was stored.
        self.assertEqual(self.bin_items(), [])
        self.assertFalse(os.path.exists(self.bin_path))

    def test_empty_table(self):
        self.orders.hard_delete()
        for delete in (self.orders.delete, self.orders.soft_delete,
                       self.orders.hard_delete):
            self.assertEqual(delete(), 0)
        self.assertEqual(self.bin_items(), [])

    def test_delete_missing_primary_key(self):
        del self.orders[999]  # No error, nothing deleted.
        self.assertEqual(len(self.orders), 3)
        self.assertEqual(self.bin_items(), [])

    def test_delete_same_rows_twice(self):
        self.assertEqual(self.orders.delete(item='widget'), 1)
        self.assertEqual(self.orders.delete(item='widget'), 0)
        self.assertEqual(self.orders.hard_delete(item='widget'), 0)
        self.assertEqual(len(self.bin_items()), 1)

    def test_null_values(self):
        self.assertEqual(self.orders.delete(qty=None), 1)
        self.assertEqual(self.items(), ['Widget', 'widget'])
        item, = self.bin_items()
        self.assertEqual(self.db.recycle_bin.rows(item.id),
                         [{'id': 3, 'item': 'gadget', 'qty': None}])
        self.db.restore(item.id)
        self.assertEqual(self.orders.hard_delete(qty=None), 1)
        self.assertEqual(self.items(), ['Widget', 'widget'])

    def test_unknown_recycle_bin_item(self):
        for action in (self.db.restore, self.db.recycle_bin.get,
                       self.db.recycle_bin.rows, self.db.recycle_bin.purge):
            with self.assertRaises(ValueError):
                action(12345)

        # Restoring twice, or after purging, fails cleanly.
        self.orders.delete(item='widget')
        first, = self.bin_items()
        self.db.restore(first.id)
        with self.assertRaises(ValueError):
            self.db.restore(first.id)
        self.orders.delete(item='widget')
        second, = self.bin_items()
        self.db.recycle_bin.purge(second.id)
        with self.assertRaises(ValueError):
            self.db.restore(second.id)
        self.assertEqual(self.items(), ['Widget', 'gadget'])

    def test_entry_added_after_delete(self):
        self.orders.delete(item='widget')
        item, = self.bin_items()

        # A new "widget" (new primary key) and a new column are added.
        self.orders.insert(item='widget', qty=10, color='red')
        self.db.restore(item.id)
        rows = sorted(self.orders.find(item='widget'), key=lambda r: r['id'])
        self.assertEqual(rows, [
            {'id': 1, 'item': 'widget', 'qty': 3, 'color': None},
            {'id': 4, 'item': 'widget', 'qty': 10, 'color': 'red'}])

        # An entry re-using the deleted primary key blocks the restore.
        self.orders.delete(id=1)
        item, = self.bin_items()
        self.orders.insert(id=1, item='replacement')
        with self.assertRaises(RestoreError):
            self.db.restore(item.id)
        self.assertEqual(self.orders.find_one(id=1)['item'], 'replacement')
        self.assertEqual(len(self.bin_items()), 1)

    # -- Table not present ---------------------------------------------------

    def test_drop_missing_table(self):
        for hard in (False, True):
            with self.assertRaises(TableNotFound) as ctx:
                self.db.drop_table('missing', hard=hard)
            self.assertEqual(str(ctx.exception),
                             'Table "missing" does not exist.')
        # Backwards compatible: also a ValueError.
        with self.assertRaises(ValueError):
            self.db.drop_table('missing')
        self.assertEqual(self.bin_items(), [])

    def test_drop_table_twice(self):
        self.db.drop_table('orders')
        with self.assertRaises(TableNotFound):
            self.db.drop_table('orders')
        with self.assertRaises(TableNotFound):
            self.db.drop_table('orders', hard=True)
        self.assertEqual(len(self.bin_items()), 1)

    def test_drop_view(self):
        self.db.query('CREATE VIEW orders_view AS SELECT * FROM orders')
        with self.assertRaises(TableNotFound):
            self.db.drop_table('orders_view')

    def test_delete_from_missing_table(self):
        # Accessing a missing table creates it (DataSet behaviour), so the
        # delete finds nothing.
        self.assertEqual(self.db['missing'].delete(), 0)
        self.assertIn('missing', self.db.tables)
        self.assertEqual(self.bin_items(), [])

        # With access control, users without the schema permission cannot
        # create the table, so nothing is created.
        self.db.create_user('alice', 'a-pw', ADMIN)
        self.db.login('alice', 'a-pw')
        self.db.create_user('bob', 'b-pw', MANAGER)
        self.db.login('bob', 'b-pw')
        with self.assertRaises(PermissionDenied):
            self.db['typo'].delete()
        self.assertNotIn('typo', self.db.tables)

    def test_stale_table_handle(self):
        orders = self.db['orders']
        self.db.drop_table('orders')
        for action in (orders.delete, orders.soft_delete, orders.hard_delete,
                       orders.insert, orders.find):
            with self.assertRaises(TableNotFound):
                action()
        with self.assertRaises(TableNotFound):
            del orders[1]
        self.assertEqual(len(self.bin_items()), 1)

    def test_table_dropped_by_another_session(self):
        other = FastDataSet(self.url)
        other.drop_table('orders', hard=True)
        other.close()
        with self.assertRaises(OperationalError):
            self.orders.delete(item='widget')
        # No copy of data that was never deleted.
        self.assertEqual(self.bin_items(), [])

    def test_restore_rows_into_recreated_table(self):
        self.orders.delete(item='widget')
        rows_item, = self.bin_items()
        self.db.drop_table('orders', hard=True)

        # Table re-created by adding an entry, without the "qty" column.
        self.db['orders'].insert(id=10, item='new')
        self.db.create_user('alice', 'a-pw', ADMIN)
        self.db.login('alice', 'a-pw')
        self.db.create_user('bob', 'b-pw', MANAGER)

        # Restoring needs the missing "qty" column -- a schema change.
        self.db.login('bob', 'b-pw')
        with self.assertRaises(PermissionDenied):
            self.db.restore(rows_item.id)
        self.assertEqual(self.db['orders'].columns, ['id', 'item'])

        self.db.login('alice', 'a-pw')
        self.assertEqual(self.db.restore(rows_item.id), 1)
        self.assertEqual(sorted(self.db['orders'].all(),
                                key=lambda r: r['id']),
                         [{'id': 1, 'item': 'widget', 'qty': 3},
                          {'id': 10, 'item': 'new', 'qty': None}])

    # -- Case sensitivity ----------------------------------------------------

    def test_values_are_case_sensitive(self):
        self.assertEqual(self.orders.delete(item='WIDGET'), 0)
        self.assertEqual(self.orders.hard_delete(item='wIdGeT'), 0)
        self.assertEqual(self.orders.delete(item='Widget'), 1)
        self.assertEqual(self.items(), ['gadget', 'widget'])
        item, = self.bin_items()
        self.assertEqual(self.db.recycle_bin.rows(item.id)[0]['item'],
                         'Widget')

    def test_column_names_case_insensitive(self):
        self.assertEqual(self.orders.delete(Item='widget'), 1)
        self.assertEqual(self.orders.hard_delete(ITEM='gadget', QTY=None), 1)
        self.assertEqual(list(self.orders.find(iTeM='Widget')),
                         [{'id': 2, 'item': 'Widget', 'qty': 4}])
        self.orders.insert(Item='new', QTY=1)
        self.orders.update(ITEM='new', Qty=2, columns=['item'])
        self.assertEqual(self.orders.columns, ['id', 'item', 'qty'])
        self.assertEqual(self.orders.find_one(item='new')['qty'], 2)

        with self.assertRaises(ValueError):
            self.orders.insert(item='a', Item='b')
        self.assertIsNone(self.orders.find_one(item='a'))

    def test_unknown_column(self):
        for delete in (self.orders.delete, self.orders.soft_delete,
                       self.orders.hard_delete, self.orders.find):
            with self.assertRaises(ColumnNotFound) as ctx:
                delete(colour='red')
            self.assertEqual(str(ctx.exception), 'Table "orders" has no '
                             'column "colour". Columns: id, item, qty.')
        # Backwards compatible: also a KeyError (raised previously).
        with self.assertRaises(KeyError):
            self.orders.delete(colour='red')
        self.assertEqual(len(self.orders), 3)
        self.assertEqual(self.bin_items(), [])

    def test_unknown_column_suggestion(self):
        # Databases with case-sensitive names suggest the right spelling.
        class CaseSensitiveDataSet(FastDataSet):
            _case_insensitive = False
        self.db.close()
        self.db = CaseSensitiveDataSet(self.url)
        with self.assertRaises(ColumnNotFound) as ctx:
            self.db['orders'].delete(Item='widget')
        self.assertEqual(str(ctx.exception), 'Table "orders" has no column '
                         '"Item". Did you mean "item"?')

    def test_table_names_case_insensitive(self):
        orders = self.db['ORDERS']
        self.assertEqual(orders.name, 'orders')
        self.assertEqual(orders.columns, ['id', 'item', 'qty'])
        self.assertTrue('Orders' in self.db)
        self.assertEqual(self.db.tables, ['orders'])

        # Deleting via a differently-cased name stores the complete rows.
        self.assertEqual(self.db['Orders'].delete(), 3)
        item, = self.db.recycle_bin.items(table='ORDERS')
        self.assertEqual(item.table, 'orders')
        self.assertEqual(len(self.db.recycle_bin.rows(item.id)[0]), 3)
        self.assertEqual(self.db.restore(item.id), 3)
        self.assertEqual(self.items(), ['Widget', 'gadget', 'widget'])

        # drop_table with a different case, restored under the real name.
        table_item = self.db.drop_table('OrDeRs')
        self.assertEqual(self.db.tables, [])
        self.assertEqual(self.db.recycle_bin.get(table_item).table, 'orders')
        self.db.restore(table_item)
        self.assertEqual(self.db.tables, ['orders'])

        self.db.drop_table('ORDERS', hard=True)
        self.assertEqual(self.db.tables, [])

    def test_restore_case_conflicts(self):
        table_item = self.db.drop_table('orders')
        self.db['Orders'].insert(item='new')
        with self.assertRaises(RestoreError) as ctx:
            self.db.restore(table_item)
        self.assertIn('a table named "Orders" already exists',
                      str(ctx.exception))

        # Rows are restored into the table, whatever its case.
        self.db['Orders'].insert(item='x', qty=1)
        self.db['ORDERS'].delete(item='x')
        rows_item = self.db.recycle_bin.items(table='orders')[0]
        self.db.drop_table('Orders', hard=True)
        self.db.query('CREATE TABLE "ORDERS" (id INTEGER PRIMARY KEY, '
                      'item TEXT, qty INTEGER)')
        self.assertEqual(self.db.restore(rows_item.id), 1)
        self.assertEqual(self.db['orders'].name, 'ORDERS')
        self.assertEqual(self.items('ORDERS'), ['x'])

    def test_reserved_tables_any_case(self):
        self.db.create_user('alice', 'a-pw', ADMIN)
        self.db.login('alice', 'a-pw')
        for name in ('_dataset_user', '_DATASET_USER', '_Dataset_User'):
            with self.assertRaises(PermissionDenied):
                self.db[name]
            with self.assertRaises(PermissionDenied):
                self.db.drop_table(name)
            with self.assertRaises(PermissionDenied):
                self.db.drop_table(name, hard=True)
        # Users are intact: alice can still log in.
        self.db.close()
        self.db = FastDataSet(self.url)
        self.db.login('alice', 'a-pw')

        # Recycle bin tables stored in the main database, too.
        self.db.close()
        database = SqliteDatabase(os.path.join(self.tmpdir, 'data.db'))
        self.db = FastDataSet(database, recycle_bin=database)
        self.db.login('alice', 'a-pw')
        self.db['orders'].delete(item='gadget')
        for name in ('_RECYCLE_BIN_ITEM', '_Recycle_Bin_Row',
                     'SQLITE_SEQUENCE'):
            with self.assertRaises(PermissionDenied):
                self.db[name]
            with self.assertRaises(PermissionDenied):
                self.db.drop_table(name, hard=True)
        self.assertEqual(len(self.db.recycle_bin.items()), 1)

    def test_non_ascii_names_not_case_folded(self):
        # Like SQLite, only A-Z are case-insensitive.
        self.db['\u00c4pfel'].insert(n=1)                   # "Apfel" with umlaut
        self.assertTrue('\u00c4PFEL' in self.db)            # ASCII part folds
        self.assertFalse('\u00e4pfel' in self.db)           # lowercase umlaut
        self.db['\u00e4pfel'].insert(n=2)                   # A different table.
        self.assertEqual(sorted(self.db.tables),
                         ['orders', '\u00c4pfel', '\u00e4pfel'])
        self.db['\u00c4PFEL'].delete()
        self.assertEqual(len(self.db['\u00c4pfel']), 0)
        self.assertEqual(len(self.db['\u00e4pfel']), 1)


class TestChunkedProcessing(BaseTestCase):
    def setUp(self):
        super(TestChunkedProcessing, self).setUp()
        self.tmpdir = tempfile.mkdtemp()
        self.url = 'sqlite:///%s' % os.path.join(self.tmpdir, 'data.db')
        self.db = FastDataSet(self.url)
        self.db.query('CREATE TABLE nums (id INTEGER PRIMARY KEY, n INTEGER, '
                      'label TEXT NOT NULL DEFAULT \'none\')')
        self.nums = self.db['nums']

    def tearDown(self):
        self.db.close()
        shutil.rmtree(self.tmpdir)
        super(TestChunkedProcessing, self).tearDown()

    def fill(self, count):
        return self.nums.insert_many({'n': i} for i in range(count))

    # -- insert_many -----------------------------------------------------------

    def test_insert_many(self):
        # Any iterable works, including a generator; batches of any size.
        self.assertEqual(self.nums.insert_many(
            ({'n': i} for i in range(25)), batch_size=7), 25)
        self.assertEqual([r['n'] for r in self.nums], list(range(25)))
        self.assertEqual(self.nums.insert_many([]), 0)
        self.assertEqual(self.nums.insert_many(iter([])), 0)

    def test_insert_many_types_match_insert(self):
        t = self.db['typed']
        row = {'s': "it's", 'i': 2 ** 40, 'f': 1.5, 'd': Decimal('9.99'),
               'ts': datetime.datetime(2024, 5, 6, 7, 8, 9, 123456),
               'dt': datetime.date(2024, 1, 2), 'b': b'\x00\xff',
               'flag': True, 'odd name': 'x', 'Quote"d': 'y'}
        t.insert(**row)  # Creates the columns and the reference row.
        t.insert_many([row, dict.fromkeys(row)])
        raw = self.db.query('SELECT * FROM typed ORDER BY id').fetchall()
        self.assertEqual(raw[1][1:], raw[0][1:])
        self.assertEqual(set(raw[2][1:]), set([None]))

    def test_new_binary_column(self):
        # Binary values create a BLOB column (previously a TEXT column,
        # which failed for non-UTF-8 bytes).
        t = self.db['files']
        t.insert(data=b'\x00\xff\x10')
        t.insert_many([{'data': b'\xfe'}, {'more': bytearray(b'\x01')}])
        self.assertIsInstance(t.model_class.data, BlobField)
        self.assertEqual([r['data'] for r in t],
                         [b'\x00\xff\x10', b'\xfe', None])

    def test_insert_many_mixed_columns(self):
        # Missing columns get the database default; order is preserved.
        self.nums.insert_many([{'n': 1}, {'n': 2, 'label': 'two'},
                               {'n': 3}, {'label': 'four'}, {}])
        self.assertEqual(
            [(r['n'], r['label']) for r in self.nums],
            [(1, 'none'), (2, 'two'), (3, 'none'), (None, 'four'),
             (None, 'none')])

    def test_insert_many_new_columns_and_case(self):
        # New columns are created; their type comes from the first non-NULL
        # value. Keys match existing columns case-insensitively (SQLite).
        self.nums.insert_many([{'N': 1, 'score': None},
                               {'n': 2, 'SCORE': 2.5}])
        self.assertEqual(self.nums.columns, ['id', 'n', 'label', 'score'])
        self.assertIsInstance(self.nums.model_class.score, FloatField)
        self.assertEqual([(r['n'], r['score']) for r in self.nums],
                         [(1, None), (2, 2.5)])
        with self.assertRaises(ValueError):
            self.nums.insert_many([{'n': 1, 'N': 2}])

    def test_insert_many_atomic(self):
        self.fill(3)
        rows = [{'id': 100 + i, 'n': i} for i in range(10)]
        rows.append({'id': 1, 'n': -1})  # Duplicate key in the last batch.
        with self.assertRaises(IntegrityError):
            self.nums.insert_many(rows, batch_size=4)
        self.assertEqual(len(self.nums), 3)  # All or nothing.

        # atomic=False: batches before the failing one are kept.
        with self.assertRaises(IntegrityError):
            self.nums.insert_many(rows, batch_size=4, atomic=False)
        self.assertEqual(len(self.nums), 3 + 8)

    def test_batch_and_chunk_size_validation(self):
        for size in (0, -1, 1.5, '10', None, True):
            with self.assertRaises(ValueError):
                self.nums.insert_many([{'n': 1}], batch_size=size)
            with self.assertRaises(ValueError):
                self.nums.chunks(size)
            with self.assertRaises(ValueError):
                self.nums.thaw(format='json', file_obj=StringIO('[]'),
                               batch_size=size)
        self.assertEqual(len(self.nums), 0)

    # -- chunks ----------------------------------------------------------------

    def test_chunks(self):
        self.fill(25)
        chunks = list(self.nums.chunks(10))
        self.assertEqual([len(c) for c in chunks], [10, 10, 5])
        self.assertEqual([r['n'] for c in chunks for r in c], list(range(25)))
        self.assertEqual([len(c) for c in self.nums.chunks(5)], [5] * 5)
        self.assertEqual([len(c) for c in self.nums.chunks(100)], [25])

        # Filters.
        self.nums.update(label='even', columns=[])
        self.nums.insert_many({'n': i, 'label': 'odd'} for i in range(5))
        odd = [r['n'] for c in self.nums.chunks(2, label='odd') for r in c]
        self.assertEqual(odd, list(range(5)))
        self.assertEqual(list(self.nums.chunks(10, label='nope')), [])

    def test_chunks_empty_table(self):
        self.assertEqual(list(self.nums.chunks(10)), [])

    def test_chunks_modify_while_iterating(self):
        # Rows can be updated or deleted while iterating: every row is
        # visited exactly once.
        self.fill(30)
        seen = []
        for chunk in self.nums.chunks(7):
            seen.extend(r['id'] for r in chunk)
            for row in chunk:
                if row['n'] % 2:
                    self.nums.delete(id=row['id'])
                else:
                    self.nums.update(id=row['id'], n=row['n'] * 10,
                                     columns=['id'])
        self.assertEqual(seen, list(range(1, 31)))
        self.assertEqual([r['n'] for r in self.nums],
                         [i * 10 for i in range(0, 30, 2)])

    def test_chunks_table_without_primary_key(self):
        self.db.query('CREATE TABLE nopk (a INTEGER)')
        nopk = self.db['nopk']
        nopk.insert_many({'a': i} for i in range(11))
        chunks = list(nopk.chunks(4))
        self.assertEqual([len(c) for c in chunks], [4, 4, 3])
        self.assertEqual(sorted(r['a'] for c in chunks for r in c),
                         list(range(11)))

    def test_chunks_errors_raised_immediately(self):
        with self.assertRaises(ColumnNotFound):
            self.nums.chunks(10, colour='red')  # Before iterating.
        with self.assertRaises(ColumnNotFound):
            self.nums.map_chunks(len, colour='red')

    # -- map_chunks ------------------------------------------------------------

    def test_map_chunks(self):
        self.fill(100)
        expected = [sum(range(i, i + 10)) for i in range(0, 100, 10)]
        self.assertEqual(list(self.nums.map_chunks(sum_n, size=10)),
                         expected)
        # Thread and process pools: same results, in the same order.
        for executor in ('thread', 'process'):
            results = self.nums.map_chunks(sum_n, size=10, workers=3,
                                           executor=executor)
            self.assertEqual(list(results), expected)
        # Filters, lambdas (threads), and returning rows.
        self.assertEqual(sum(self.nums.map_chunks(len, size=7, n=5)), 1)
        doubled = self.nums.map_chunks(
            lambda rows: [r['n'] * 2 for r in rows], size=30, workers=2)
        self.assertEqual([v for part in doubled for v in part],
                         [i * 2 for i in range(100)])

    def test_map_chunks_lazy(self):
        self.fill(30)
        calls = []
        def fn(rows):
            calls.append(len(rows))
            return len(rows)
        results = self.nums.map_chunks(fn, size=10)
        self.assertEqual(calls, [])  # Nothing runs until results are used.
        self.assertEqual(next(results), 10)
        self.assertEqual(calls, [10])

    def test_map_chunks_results_written_back(self):
        # Typical pattern: compute in parallel, write in the caller.
        self.fill(20)
        out = self.db['squares']
        for rows in self.nums.map_chunks(
                lambda chunk: [{'n': r['n'], 'sq': r['n'] ** 2}
                               for r in chunk], size=6, workers=3):
            out.insert_many(rows)
        self.assertEqual([r['sq'] for r in out], [i * i for i in range(20)])

    def test_map_chunks_errors(self):
        self.fill(30)
        with self.assertRaises(TypeError):
            self.nums.map_chunks('not callable')
        for workers in (0, -1, 1.5):
            with self.assertRaises(ValueError):
                self.nums.map_chunks(len, workers=workers)
        with self.assertRaises(ValueError):
            self.nums.map_chunks(len, executor='spark')
        # Lambdas cannot be sent to processes: clear error, up front.
        with self.assertRaises(TypeError) as ctx:
            self.nums.map_chunks(lambda rows: 1, workers=2,
                                 executor='process')
        self.assertIn('top level of a module', str(ctx.exception))

        # An exception in fn is raised to the caller, for any executor.
        def fail(rows):
            if rows[0]['n'] >= 10:
                raise ZeroDivisionError('bad chunk')
            return len(rows)
        for workers in (1, 3):
            results = self.nums.map_chunks(fail, size=10, workers=workers)
            with self.assertRaises(ZeroDivisionError):
                list(results)

    def test_permissions(self):
        self.fill(5)
        self.db.create_user('alice', 'a-pw', ADMIN)
        self.db.login('alice', 'a-pw')
        self.db.create_user('carol', 'c-pw', WORKER)
        self.db.logout()
        for action in (lambda: self.nums.chunks(2),
                       lambda: self.nums.map_chunks(len),
                       lambda: self.nums.insert_many([{'n': 1}])):
            with self.assertRaises(PermissionDenied):
                action()
        self.db.login('carol', 'c-pw')
        self.assertEqual(sum(self.nums.map_chunks(len, size=2)), 5)
        self.assertEqual(self.nums.insert_many([{'n': 1}]), 1)
        # Workers cannot create columns.
        with self.assertRaises(PermissionDenied):
            self.nums.insert_many([{'n': 1, 'new_column': 1}])
        self.assertEqual(len(self.nums), 6)

    # -- Import / export -------------------------------------------------------

    def test_thaw_batches_and_atomic(self):
        data = json.dumps([{'id': i, 'n': i} for i in range(1, 11)])
        self.assertEqual(self.nums.thaw(format='json', file_obj=StringIO(data),
                                        batch_size=3), 10)
        self.assertEqual(len(self.nums), 10)

        # A failing row in a later batch: nothing is imported.
        buf = StringIO()
        writer = csv.writer(buf)
        writer.writerow(['id', 'n'])
        for i in range(11, 30):
            writer.writerow([i, i])
        writer.writerow([5, 5])  # Duplicate primary key.
        buf.seek(0)
        with self.assertRaises(IntegrityError):
            self.nums.thaw(format='csv', file_obj=buf, batch_size=4)
        self.assertEqual(len(self.nums), 10)

    def test_custom_importer_without_batch_size(self):
        # Importers written before batching existed keep working.
        from playhouse.dataset import JSONImporter
        class LegacyImporter(JSONImporter):
            def __init__(self, table, strict=False, iso8601_datetimes=False,
                         base64_bytes=False):
                super(LegacyImporter, self).__init__(table, strict,
                                                     iso8601_datetimes,
                                                     base64_bytes)
        class CustomDataSet(FastDataSet):
            def get_import_formats(self):
                formats = super(CustomDataSet, self).get_import_formats()
                formats['legacy'] = LegacyImporter
                return formats
        self.db.close()
        self.db = CustomDataSet(self.url)
        self.assertEqual(self.db.thaw('nums', format='legacy',
                                      file_obj=StringIO('[{"n": 1}]')), 1)

    def test_freeze_streaming_output_unchanged(self):
        self.nums.insert_many([{'n': 1, 'label': 'h\u00e9llo "x"'},
                               {'n': None}])
        rows = list(self.nums.all())
        for kwargs in ({}, {'sort_keys': True}, {'ensure_ascii': False},
                       {'separators': (',', ':')}, {'indent': 2}):
            buf = StringIO()
            self.db.freeze(self.nums.all(), 'json', file_obj=buf, **kwargs)
            self.assertEqual(buf.getvalue(), json.dumps(rows, **kwargs))
        buf = StringIO()
        self.db.freeze(self.nums.find(n=12345), 'json', file_obj=buf)
        self.assertEqual(buf.getvalue(), '[]')

    def test_memory_does_not_grow_with_table_size(self):
        # Exports, soft deletes and restores stream the data in chunks, so
        # their peak memory stays small. (Loading all 20,000 rows at once
        # used 4-12 MB; streaming uses ~1 MB.)
        import tracemalloc
        self.nums.insert_many({'n': i, 'label': 'x' * 50}
                              for i in range(20000))
        def peak_mb(fn):
            tracemalloc.start()
            try:
                fn()
                return tracemalloc.get_traced_memory()[1] / 1e6
            finally:
                tracemalloc.stop()
        path = os.path.join(self.tmpdir, 'out')
        self.assertLess(peak_mb(lambda: self.db.freeze(
            self.nums.all(), 'csv', filename=path)), 3)
        self.assertLess(peak_mb(lambda: self.db.freeze(
            self.nums.all(), 'json', filename=path)), 3)
        self.assertLess(peak_mb(lambda: self.nums.delete()), 3)
        item, = self.db.recycle_bin.items()
        self.assertLess(peak_mb(lambda: self.db.restore(item.id)), 3)
        self.assertEqual(len(self.nums), 20000)

    # -- Soft delete, drop and restore in chunks -------------------------------

    def test_delete_drop_restore_multiple_chunks(self):
        self.fill(25)
        original = list(self.nums.all())
        with mock.patch('playhouse.dataset.DEFAULT_CHUNK_SIZE', 4):
            self.assertEqual(self.nums.delete(), 25)
            item, = self.db.recycle_bin.items()
            self.assertEqual(item.rows, 25)
            self.assertEqual(self.db.recycle_bin.rows(item.id), original)
            self.assertEqual(self.db.restore(item.id), 25)
            self.assertEqual(list(self.nums.all()), original)

            table_item = self.db.drop_table('nums')
            self.assertEqual(self.db.recycle_bin.get(table_item).rows, 25)
            self.assertEqual(self.db.restore(table_item), 25)
            self.assertEqual(list(self.db['nums'].all()), original)

            # Table without a primary key.
            self.db.query('CREATE TABLE nopk (a INTEGER)')
            nopk = self.db['nopk']
            nopk.insert_many({'a': i} for i in range(10))
            self.assertEqual(nopk.delete(), 10)
            item = self.db.recycle_bin.items()[0]
            self.assertEqual(item.rows, 10)
            self.db.restore(item.id)
            self.assertEqual(sorted(r['a'] for r in nopk), list(range(10)))
