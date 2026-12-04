import base64
import collections
import csv
import datetime
import hashlib
import hmac
import json
import operator
import os
import pickle
import sqlite3
import uuid
from collections import namedtuple
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from functools import reduce
from urllib.parse import urlparse

from peewee import *
from peewee import _StringField
from peewee import Entity
from peewee import __exception_wrapper__ as _exception_wrapper
from peewee import NodeList
from playhouse.db_url import connect
from playhouse.migrate import migrate
from playhouse.migrate import SchemaMigrator
from playhouse.reflection import Introspector


# User roles. Access control is opt-in: it is enabled for a database once the
# first (admin) user has been created with DataSet.create_user().
ADMIN = 'admin'
MANAGER = 'manager'
WORKER = 'worker'

# Permissions that can be granted to a role.
READ = 'read'                   # Read rows (find, all, iterate, len, ...).
WRITE = 'write'                 # Insert and update rows.
DELETE = 'delete'               # Delete rows.
EXPORT = 'export'               # Export data (freeze).
IMPORT = 'import'               # Bulk-import data (thaw).
SCHEMA = 'schema'               # Create tables, columns and indexes.
QUERY = 'query'                 # Execute raw SQL via DataSet.query().
MANAGE_USERS = 'manage_users'   # Create, modify and delete users.
RESTORE = 'restore'             # View the recycle bin and restore from it.
PURGE = 'purge'                 # Permanently delete from the recycle bin.
HARD_DELETE = 'hard_delete'     # Delete permanently, bypassing recycle bin.

ALL_PERMISSIONS = frozenset((READ, WRITE, DELETE, EXPORT, IMPORT, SCHEMA,
                             QUERY, MANAGE_USERS, RESTORE, PURGE,
                             HARD_DELETE))

ROLE_PERMISSIONS = {
    ADMIN: ALL_PERMISSIONS,
    MANAGER: frozenset((READ, WRITE, DELETE, EXPORT, IMPORT, RESTORE)),
    WORKER: frozenset((READ, WRITE, EXPORT)),
}

# Public representation of a user -- never exposes the password hash.
DataSetUser = namedtuple('DataSetUser', ('username', 'role'))


class AccessError(Exception): pass
class AuthenticationError(AccessError): pass
class PermissionDenied(AccessError): pass
class RestoreError(Exception): pass


class _NotFound(KeyError, ValueError):
    # Subclasses KeyError and ValueError, which were raised previously, so
    # existing error handling keeps working -- but with a readable message.
    def __str__(self):
        return str(self.args[0]) if self.args else ''

class TableNotFound(_NotFound): pass
class ColumnNotFound(_NotFound): pass


# SQLite compares table and column names case-insensitively, but only for the
# ASCII letters A-Z ("Orders" == "ORDERS", but "\u00c4" != "\u00e4").
_ASCII_LOWER = str.maketrans('ABCDEFGHIJKLMNOPQRSTUVWXYZ',
                             'abcdefghijklmnopqrstuvwxyz')


def _ascii_lower(name):
    return name.translate(_ASCII_LOWER)


# -- Chunked processing helpers ----------------------------------------------

DEFAULT_CHUNK_SIZE = 1000


def _max_variables(database):
    # Maximum number of bound parameters in one statement.
    if isinstance(database, SqliteDatabase):
        return 32766 if sqlite3.sqlite_version_info >= (3, 32, 0) else 999
    return 32766


def _check_chunk_size(size):
    if not isinstance(size, int) or isinstance(size, bool) or size < 1:
        raise ValueError('Chunk size must be a positive integer, got %r.'
                         % (size,))


def _iter_chunks(query, model, size):
    """
    Yield the rows of a select ``query`` as lists of at most ``size`` dicts.

    Uses keyset pagination on the primary key ("WHERE id > last ORDER BY id
    LIMIT size"): each chunk is a short, fast query, memory stays bounded and
    no cursor is held open between chunks -- so rows may be safely updated or
    deleted while iterating. Tables without a simple primary key are streamed
    with a single cursor instead.
    """
    pk = model._meta.primary_key
    if not pk or isinstance(pk, CompositeKey):
        batch = []
        for row in query.dicts().iterator():
            batch.append(row)
            if len(batch) == size:
                yield batch
                batch = []
        if batch:
            yield batch
        return

    last = None
    while True:
        q = query.order_by(pk)
        if last is not None:
            q = q.where(pk > last)
        rows = list(q.limit(size).dicts())
        if not rows:
            return
        yield rows
        if len(rows) < size:
            return
        last = rows[-1][pk.name]


def _executemany(database, model, fields, params):
    """SQLite: prepare a single-row INSERT once and let the driver execute it
    for every row -- much faster than generating one large multi-row
    statement. ``params`` contains the already-converted (db_value) values
    for ``fields``, one list per row."""
    meta = model._meta
    quote = lambda node: database.get_sql_context().sql(node).query()[0]
    sql = 'INSERT INTO %s (%s) VALUES (%s)' % (
        quote(Entity(*filter(None, (meta.schema, meta.table_name)))),
        ', '.join(quote(Entity(f.column_name)) for f in fields),
        ', '.join([database.param] * len(fields)))
    # Translate driver errors to peewee's (e.g. IntegrityError).
    with _exception_wrapper:
        database.cursor().executemany(sql, params)


def _parallel_map(fn, chunks, workers, executor):
    """Apply ``fn`` to each chunk using a pool of workers, yielding results in
    order. At most ``2 * workers`` chunks are in memory at any time."""
    pool_class = (ThreadPoolExecutor if executor == 'thread'
                  else ProcessPoolExecutor)
    pool = pool_class(max_workers=workers)
    pending = collections.deque()
    try:
        for chunk in chunks:
            pending.append(pool.submit(fn, chunk))
            if len(pending) >= 2 * workers:
                yield pending.popleft().result()
        while pending:
            yield pending.popleft().result()
    finally:
        for future in pending:
            future.cancel()
        pool.shutdown(wait=True)

# Entry in the recycle bin: deleted rows, or a dropped table (with its rows).
RecycleBinItem = namedtuple('RecycleBinItem', (
    'id', 'kind', 'table', 'rows', 'deleted_at', 'deleted_by', 'expires_at'))

# Values that JSON cannot represent are stored as {_TYPE_KEY: type, 'value':
# text} so that they are restored with their original Python type.
_TYPE_KEY = '__dataset_type__'


def _encode_value(value):
    if isinstance(value, datetime.datetime):
        return {_TYPE_KEY: 'datetime', 'value': value.isoformat()}
    elif isinstance(value, datetime.date):
        return {_TYPE_KEY: 'date', 'value': value.isoformat()}
    elif isinstance(value, datetime.time):
        return {_TYPE_KEY: 'time', 'value': value.isoformat()}
    elif isinstance(value, Decimal):
        return {_TYPE_KEY: 'decimal', 'value': str(value)}
    elif isinstance(value, uuid.UUID):
        return {_TYPE_KEY: 'uuid', 'value': str(value)}
    elif isinstance(value, (bytes, bytearray, memoryview)):
        return {_TYPE_KEY: 'bytes',
                'value': base64.b64encode(bytes(value)).decode('ascii')}
    raise TypeError('Unable to store %r in the recycle bin.' % (value,))


_decoders = {
    'datetime': datetime.datetime.fromisoformat,
    'date': datetime.date.fromisoformat,
    'time': datetime.time.fromisoformat,
    'decimal': Decimal,
    'uuid': uuid.UUID,
    'bytes': base64.b64decode,
}


def _decode_value(obj):
    if len(obj) == 2 and obj.get(_TYPE_KEY) in _decoders and 'value' in obj:
        return _decoders[obj[_TYPE_KEY]](obj['value'])
    return obj


def _hash_password(password, iterations, salt=None):
    salt = salt if salt is not None else os.urandom(16)
    digest = hashlib.pbkdf2_hmac('sha256', password.encode('utf8'), salt,
                                 iterations)
    return 'pbkdf2_sha256$%d$%s$%s' % (iterations, salt.hex(), digest.hex())


def _check_password(password, encoded):
    try:
        algorithm, iterations, salt, _ = encoded.split('$')
        iterations = int(iterations)
        salt = bytes.fromhex(salt)
    except (AttributeError, ValueError):
        return False
    if algorithm != 'pbkdf2_sha256':
        return False
    return hmac.compare_digest(_hash_password(password, iterations, salt),
                               encoded)


class _AutoIncrementField(AutoField):
    # SQLite AUTOINCREMENT: ids are never reused, so a recycle bin item id
    # always refers to the same deleted data.
    def ddl(self, ctx):
        return NodeList((super(_AutoIncrementField, self).ddl(ctx),
                         SQL('AUTOINCREMENT')))


class RecycleBin(object):
    """
    Stores deleted rows and dropped tables in a separate database, from which
    they can be restored with DataSet.restore(). Items are permanently removed
    once they are older than ``retention_days``.
    """
    item_table = '_recycle_bin_item'
    row_table = '_recycle_bin_row'

    def __init__(self, dataset, database, retention_days=30):
        self.dataset = dataset
        self.database = database
        self.retention_days = retention_days
        self._ready = False

        recycle_db = database
        if isinstance(database, SqliteDatabase):
            id_field = _AutoIncrementField()
        else:
            id_field = AutoField()

        class BaseModel(Model):
            class Meta:
                database = recycle_db

        class Item(BaseModel):
            id = id_field
            kind = CharField(max_length=16)  # 'rows' or 'table'.
            table_name = CharField(max_length=255)
            row_count = IntegerField(default=0)
            schema = TextField(null=True)  # JSON list of [sql, params].
            deleted_at = DateTimeField(index=True)  # UTC.
            deleted_by = CharField(max_length=255, null=True)

            class Meta:
                table_name = self.item_table

        class Row(BaseModel):
            item = ForeignKeyField(Item, on_delete='CASCADE')
            data = TextField()  # JSON.

            class Meta:
                table_name = self.row_table

        self.Item = Item
        self.Row = Row

    def __repr__(self):
        return '<RecycleBin: %s>' % self.database.database

    def _now(self):
        # Naive UTC timestamp.
        now = datetime.datetime.now(datetime.timezone.utc)
        return now.replace(tzinfo=None)

    def _exists(self):
        if self._ready:
            return True
        db = self.database
        if isinstance(db, SqliteDatabase) and db.database != ':memory:' and \
           not os.path.exists(db.database):
            # Do not create an empty recycle-bin file just by checking.
            return False
        if self.Item.table_exists():
            self._enable_auto_vacuum()
            self._ready = True
        return self._ready

    def _setup(self):
        if not self._ready:
            self._enable_auto_vacuum()
            self.database.create_tables([self.Item, self.Row], safe=True)
            self._ready = True

    def _enable_auto_vacuum(self):
        # SQLite files do not shrink when data is deleted -- the free space is
        # kept for re-use. With auto_vacuum=FULL the recycle bin file shrinks
        # when items are purged or expire. Only applied to a dedicated,
        # on-disk SQLite recycle bin (never to the main database).
        db = self.database
        if (not isinstance(db, SqliteDatabase) or db is self.dataset._database
                or db.database == ':memory:' or db.in_transaction()):
            return
        if db.execute_sql('PRAGMA auto_vacuum').fetchone()[0] != 1:
            db.execute_sql('PRAGMA auto_vacuum = FULL')
            # Converts an existing file (one-off); instant for a new one.
            db.execute_sql('VACUUM')

    def _to_item(self, item):
        expires_at = None
        if self.retention_days is not None:
            expires_at = (item.deleted_at +
                          datetime.timedelta(days=self.retention_days))
        return RecycleBinItem(item.id, item.kind, item.table_name,
                              item.row_count, item.deleted_at,
                              item.deleted_by, expires_at)

    def _get(self, item_id):
        item = None
        if self._exists():
            item = self.Item.get_or_none(self.Item.id == item_id)
        if item is None:
            raise ValueError('Recycle bin item %s does not exist (it may '
                             'have expired).' % item_id)
        return item

    def iter_rows(self, item_id, size=DEFAULT_CHUNK_SIZE):
        # Internal: yield an item's rows in chunks (bounded memory).
        query = (self.Row
                 .select(self.Row.id, self.Row.data)
                 .where(self.Row.item == item_id)
                 .order_by(self.Row.id))
        last = 0
        while True:
            batch = list(query.where(self.Row.id > last).limit(size).tuples())
            if not batch:
                return
            yield [json.loads(data, object_hook=_decode_value)
                   for _, data in batch]
            last = batch[-1][0]

    def _load_rows(self, item_id):
        return [row for rows in self.iter_rows(item_id) for row in rows]

    def create_item(self, kind, table, schema=None):
        # Internal: called by DataSet before data is deleted.
        self._setup()
        user = self.dataset.current_user
        item = self.Item.create(
            kind=kind,
            table_name=table,
            row_count=0,
            schema=json.dumps(schema) if schema is not None else None,
            deleted_at=self._now(),
            deleted_by=user.username if user is not None else None)
        return item.id

    def add_rows(self, item_id, rows):
        # Internal: append a chunk of rows to an item.
        encode = json.JSONEncoder(default=_encode_value).encode
        with self.database.atomic():
            if isinstance(self.database, SqliteDatabase):
                _executemany(self.database, self.Row,
                             [self.Row.item, self.Row.data],
                             [(item_id, encode(row)) for row in rows])
            else:
                for batch in chunked(rows, 100):
                    self.Row.insert_many([
                        {'item': item_id, 'data': encode(row)}
                        for row in batch]).execute()
            (self.Item
             .update(row_count=self.Item.row_count + len(rows))
             .where(self.Item.id == item_id)
             .execute())

    def add(self, kind, table, rows, schema=None):
        # Internal: store a complete item.
        item_id = self.create_item(kind, table, schema)
        try:
            self.add_rows(item_id, rows)
        except Exception:
            self._discard_quietly(item_id)
            raise
        return item_id

    def discard(self, item_id):
        # Internal: remove an item without permission checks.
        with self.database.atomic():
            self.Row.delete().where(self.Row.item == item_id).execute()
            return self.Item.delete().where(self.Item.id == item_id).execute()

    def _discard_quietly(self, item_id):
        # Internal: undo add() after the deletion failed. Errors are ignored
        # so the original error is raised -- a leftover copy is harmless.
        try:
            self.discard(item_id)
        except Exception:
            pass

    def items(self, table=None):
        self.dataset.check_permission(RESTORE)
        if not self._exists():
            return []
        query = self.Item.select().order_by(self.Item.deleted_at.desc(),
                                            self.Item.id.desc())
        items = [self._to_item(item) for item in query]
        if table is not None:
            items = [item for item in items if self.dataset._find_name(
                item.table, [table]) is not None]
        return items

    def get(self, item_id):
        self.dataset.check_permission(RESTORE)
        return self._to_item(self._get(item_id))

    def rows(self, item_id):
        self.dataset.check_permission(RESTORE)
        self._get(item_id)
        return self._load_rows(item_id)

    def purge(self, item_id):
        """Permanently delete an item from the recycle bin."""
        self.dataset.check_permission(PURGE)
        self._get(item_id)
        self.discard(item_id)

    def empty(self):
        """Permanently delete everything in the recycle bin."""
        self.dataset.check_permission(PURGE)
        if not self._exists():
            return 0
        with self.database.atomic():
            self.Row.delete().execute()
            return self.Item.delete().execute()

    def purge_expired(self):
        """Permanently delete items older than ``retention_days``. Runs
        automatically; does not require any permission."""
        if self.retention_days is None or not self._exists():
            return 0
        cutoff = self._now() - datetime.timedelta(days=self.retention_days)
        with self.database.atomic():
            expired = (self.Item
                       .select(self.Item.id)
                       .where(self.Item.deleted_at < cutoff))
            self.Row.delete().where(self.Row.item.in_(expired)).execute()
            return (self.Item
                    .delete()
                    .where(self.Item.deleted_at < cutoff)
                    .execute())

    def close(self):
        if self.database is not self.dataset._database:
            if not self.database.is_closed():
                self.database.close()
            # An in-memory database is gone once closed.
            if self.database.database == ':memory:':
                self._ready = False


class DataSet(object):
    # Mapping of role -> permissions. Override in a subclass to customize
    # the available roles or what each role is allowed to do.
    role_permissions = ROLE_PERMISSIONS
    password_iterations = 260000
    recycle_bin_class = RecycleBin

    def __init__(self, url, include_views=False, users_table='_dataset_user',
                 recycle_bin=None, recycle_days=30, **kwargs):
        if isinstance(url, Database):
            self._database = url
            self._database_path = self._database.database
        else:
            parse_result = urlparse(url)
            self._database_path = parse_result.path[1:]

            # Connect to the database.
            self._database = connect(url)

        # Open a connection if one does not already exist.
        self._database.connect(reuse_if_open=True)

        # Introspect the database and generate models.
        self._introspector = Introspector.from_database(self._database)
        self._include_views = include_views
        self._model_kwargs = kwargs
        self._models = self._introspector.generate_models(
            skip_invalid=True,
            literal_column_names=True,
            include_views=self._include_views,
            **self._model_kwargs)
        self._migrator = SchemaMigrator.from_database(self._database)

        class BaseModel(Model):
            class Meta:
                database = self._database
        self._base_model = BaseModel
        self._export_formats = self.get_export_formats()
        self._import_formats = self.get_import_formats()

        # User schema / access control.
        self._users_table = users_table
        self._user_model = self._create_user_model(users_table)
        self._access_control = users_table in self._database.get_tables()
        self._user = None

        # Recycle bin for deleted rows and dropped tables.
        self._recycle_bin = self._create_recycle_bin(recycle_bin, recycle_days)
        if self._recycle_bin is not None:
            self._recycle_bin.purge_expired()

    def _create_recycle_bin(self, recycle_bin, recycle_days):
        if recycle_bin is False:
            return None  # Disabled: deletions are permanent.
        elif recycle_bin is None or recycle_bin is True:
            database = self._default_recycle_database()
        elif isinstance(recycle_bin, Database):
            database = recycle_bin
        else:
            database = connect(recycle_bin)
        return self.recycle_bin_class(self, database, recycle_days)

    def _default_recycle_database(self):
        db = self._database
        if isinstance(db, SqliteDatabase):
            if db.database in ('', ':memory:'):
                return SqliteDatabase(':memory:')
            # "data.db" -> "data_recycle_bin.db", in the same directory.
            root, ext = os.path.splitext(db.database)
            return SqliteDatabase(root + '_recycle_bin' + (ext or '.db'))
        # Other databases: a SQLite file in the current directory.
        return SqliteDatabase(os.path.abspath(
            '%s_recycle_bin.db' % (db.database or 'dataset')))

    @property
    def recycle_bin(self):
        return self._recycle_bin

    @property
    def _case_insensitive(self):
        # SQLite table and column names are case-insensitive. (Postgres uses
        # exact, quoted names; MySQL depends on server configuration.)
        return isinstance(self._database, SqliteDatabase)

    def _find_name(self, name, names):
        """Return the entry of ``names`` that ``name`` refers to, or None."""
        if name in names:
            return name
        if self._case_insensitive:
            key = _ascii_lower(name)
            for candidate in names:
                if _ascii_lower(candidate) == key:
                    return candidate
        return None

    def _is_reserved(self, table):
        return self._find_name(table, self._reserved_tables()) is not None

    def _reserved_tables(self):
        reserved = set((self._users_table,))
        rb = self._recycle_bin
        if rb is not None and rb.database is self._database:
            reserved.update((rb.item_table, rb.row_table))
            if isinstance(self._database, SqliteDatabase):
                # Created by SQLite for the recycle bin's AUTOINCREMENT ids.
                reserved.add('sqlite_sequence')
        return reserved

    def _create_user_model(self, users_table):
        class UserModel(Model):
            username = CharField(max_length=255, unique=True)
            role = CharField(max_length=32)
            password = CharField(max_length=255)
            created = DateTimeField(default=datetime.datetime.now)

            class Meta:
                database = self._database
                table_name = users_table

        return UserModel

    # User management and access control.

    @property
    def access_control_enabled(self):
        return self._access_control

    @property
    def current_user(self):
        return self._user

    def _validate_role(self, role):
        if role not in self.role_permissions:
            raise ValueError('Unknown role "%s". Use one of %s.' % (
                role, ', '.join(sorted(self.role_permissions))))

    def _get_user(self, username):
        user = (self._user_model
                .get_or_none(self._user_model.username == username))
        if user is None:
            raise ValueError('User "%s" does not exist.' % username)
        return user

    def _count_admins(self):
        return (self._user_model
                .select()
                .where(self._user_model.role == ADMIN)
                .count())

    def has_permission(self, permission):
        if not self._access_control:
            return True
        if self._user is None:
            return False
        perms = self.role_permissions.get(self._user.role, ())
        return permission in perms

    def check_permission(self, permission):
        if self.has_permission(permission):
            return
        if self._user is None:
            raise PermissionDenied('Login required: access control is '
                                   'enabled for this database.')
        raise PermissionDenied('User "%s" (role: %s) does not have the "%s" '
                               'permission.' % (self._user.username,
                                                self._user.role, permission))

    def _require_login(self):
        if self._access_control and self._user is None:
            raise PermissionDenied('Login required: access control is '
                                   'enabled for this database.')

    def create_user(self, username, password, role=WORKER):
        if not username:
            raise ValueError('A username is required.')
        if not password:
            raise ValueError('A password is required.')
        self._validate_role(role)

        if not self._access_control:
            # Bootstrapping: the first user must be an admin, otherwise
            # nobody would be able to manage users afterwards.
            if role != ADMIN:
                raise ValueError('The first user must have the "%s" role.'
                                 % ADMIN)
            self._user_model.create_table(safe=True)
        else:
            self.check_permission(MANAGE_USERS)

        with self._database.atomic():
            if self._user_model.get_or_none(
                    self._user_model.username == username) is not None:
                raise ValueError('User "%s" already exists.' % username)
            self._user_model.create(
                username=username,
                role=role,
                password=_hash_password(password, self.password_iterations))

        self._access_control = True
        return DataSetUser(username, role)

    def login(self, username, password):
        if not self._access_control:
            raise AuthenticationError('Access control is not enabled: no '
                                      'users have been created.')
        user = (self._user_model
                .get_or_none(self._user_model.username == username))
        if user is None:
            # Hash anyway so that response time does not reveal whether the
            # username exists.
            _hash_password(password, self.password_iterations)
            raise AuthenticationError('Invalid username or password.')
        if not _check_password(password, user.password):
            raise AuthenticationError('Invalid username or password.')
        self._user = DataSetUser(user.username, user.role)
        return self._user

    def logout(self):
        self._user = None

    def users(self):
        self.check_permission(MANAGE_USERS)
        query = self._user_model.select().order_by(self._user_model.username)
        return [DataSetUser(u.username, u.role) for u in query]

    def set_role(self, username, role):
        self.check_permission(MANAGE_USERS)
        self._validate_role(role)
        with self._database.atomic():
            user = self._get_user(username)
            if (user.role == ADMIN and role != ADMIN and
                    self._count_admins() == 1):
                raise ValueError('Cannot change the role of the last admin.')
            user.role = role
            user.save()
        if self._user is not None and self._user.username == username:
            self._user = DataSetUser(username, role)
        return DataSetUser(username, role)

    def set_password(self, username, password):
        # Users may change their own password, otherwise MANAGE_USERS is
        # required.
        if self._user is None or self._user.username != username:
            self.check_permission(MANAGE_USERS)
        if not password:
            raise ValueError('A password is required.')
        user = self._get_user(username)
        user.password = _hash_password(password, self.password_iterations)
        user.save()

    def delete_user(self, username):
        self.check_permission(MANAGE_USERS)
        with self._database.atomic():
            user = self._get_user(username)
            if user.role == ADMIN and self._count_admins() == 1:
                raise ValueError('Cannot delete the last admin.')
            user.delete_instance()
        if self._user is not None and self._user.username == username:
            self._user = None

    def __repr__(self):
        return '<DataSet: %s>' % self._database_path

    def get_export_formats(self):
        return {
            'csv': CSVExporter,
            'json': JSONExporter,
            'tsv': TSVExporter}

    def get_import_formats(self):
        return {
            'csv': CSVImporter,
            'json': JSONImporter,
            'tsv': TSVImporter}

    def __getitem__(self, table):
        if self._is_reserved(table):
            raise PermissionDenied('"%s" is reserved for internal use (users '
                                   'or recycle bin).' % table)
        self._require_login()
        tables = self.tables
        existing = self._find_name(table, tables)
        if existing is None:
            # Accessing a missing table creates it.
            self.check_permission(SCHEMA)
        else:
            table = existing  # E.g. "ORDERS" -> "orders" on SQLite.
            if table not in self._models:
                self.update_cache(table)
        return Table(self, table, self._models.get(table))

    @property
    def tables(self):
        reserved = self._reserved_tables()
        tables = [t for t in self._database.get_tables()
                  if t not in reserved]
        if self._include_views:
            tables += self.views
        return tables

    @property
    def views(self):
        return [v.name for v in self._database.get_views()]

    def __contains__(self, table):
        return self._find_name(table, self.tables) is not None

    def connect(self, reuse_if_open=False):
        self._database.connect(reuse_if_open=reuse_if_open)

    def close(self):
        if self._recycle_bin is not None:
            self._recycle_bin.close()
        self._database.close()

    def drop_table(self, table, hard=False):
        """
        Drop a table. By default (soft delete) the table -- its schema and
        rows -- is moved to the recycle bin, from which it can be restored,
        and the recycle bin item id is returned. With ``hard=True``, or if
        the recycle bin is disabled, the table is dropped permanently and
        None is returned.
        """
        if self._is_reserved(table):
            raise PermissionDenied('"%s" is reserved for internal use.'
                                   % table)
        self.check_permission(SCHEMA)
        if hard:
            self.check_permission(HARD_DELETE)
        existing = self._find_name(table, self._database.get_tables())
        if existing is None:
            raise TableNotFound('Table "%s" does not exist.' % table)
        table = existing

        self.update_cache(table)
        model = self._models[table]
        item_id = None
        try:
            if self._recycle_bin is not None and not hard:
                # Store a copy first, so data is never lost if dropping fails.
                item_id = self._recycle_bin.create_item(
                    'table', table, self._table_schema(table, model))
                for rows in _iter_chunks(model.select(), model,
                                         DEFAULT_CHUNK_SIZE):
                    self._recycle_bin.add_rows(item_id, rows)
            with self._database.atomic():
                model.drop_table(safe=False)
        except Exception:
            if item_id is not None:
                self._recycle_bin._discard_quietly(item_id)
            raise
        self._models.pop(table, None)
        if self._recycle_bin is not None:
            self._recycle_bin.purge_expired()
        return item_id

    def _table_schema(self, table, model):
        # Statements needed to re-create the table, as a list of [sql, params].
        if isinstance(self._database, SqliteDatabase):
            # Use the original SQL, which preserves defaults, constraints,
            # indexes and triggers exactly.
            curs = self._database.execute_sql(
                'SELECT sql FROM sqlite_master WHERE tbl_name = ? AND '
                'sql IS NOT NULL ORDER BY (type != \'table\'), rowid',
                (table,))
            return [[sql, []] for sql, in curs.fetchall()]

        # Other databases: re-create from the introspected model (column
        # types, nullability, primary key and indexes).
        queries = [model._schema._create_table(safe=False)]
        queries.extend(model._schema._create_indexes(safe=False))
        statements = []
        for query in queries:
            sql, params = self._database.get_sql_context().sql(query).query()
            statements.append([sql, list(params)])
        return statements

    def restore(self, item_id):
        """
        Restore deleted rows or a dropped table from the recycle bin. Returns
        the number of rows restored.
        """
        if self._recycle_bin is None:
            raise ValueError('The recycle bin is disabled.')
        self.check_permission(RESTORE)
        item = self._recycle_bin._get(item_id)
        if item.kind == 'table':
            self.check_permission(SCHEMA)
        table = item.table_name
        existing = self._find_name(table, self._database.get_tables())

        if item.kind == 'table' and existing is not None:
            raise RestoreError('Cannot restore table "%s": a table named "%s" '
                               'already exists.' % (table, existing))
        elif item.kind == 'rows':
            if existing is None:
                raise RestoreError('Cannot restore rows: table "%s" no longer '
                                   'exists. Restore the table first.' % table)
            table = existing

        count = 0
        try:
            with self._database.atomic():
                if item.kind == 'table':
                    for sql, params in json.loads(item.schema):
                        self._database.execute_sql(sql, params)
                self.update_cache(table)
                tbl = Table(self, table, self._models[table])
                # Batched inserts, chunk by chunk. Columns removed since the
                # delete are re-created (requires the schema permission).
                for rows in self._recycle_bin.iter_rows(item_id):
                    count += tbl._insert_chunk(rows)
        except IntegrityError as exc:
            if item.kind == 'table':
                self._models.pop(table, None)
            raise RestoreError('Cannot restore item %s into "%s": %s (a row '
                               'with the same primary key may already '
                               'exist).' % (item_id, table, exc))
        except Exception:
            if item.kind == 'table':
                self._models.pop(table, None)
            raise

        self._recycle_bin.discard(item_id)
        return count

    def update_cache(self, table=None):
        if table:
            dependencies = [table]
            if table in self._models:
                model_class = self._models[table]
                dependencies.extend([
                    related._meta.table_name for _, related, _ in
                    model_class._meta.model_graph()])
            else:
                dependencies.extend(self.get_table_dependencies(table))
        else:
            dependencies = None  # Update all tables.
            self._models = {}
        updated = self._introspector.generate_models(
            skip_invalid=True,
            table_names=dependencies,
            literal_column_names=True,
            include_views=self._include_views,
            **self._model_kwargs)
        self._models.update(updated)

    def get_table_dependencies(self, table):
        stack = [table]
        accum = []
        seen = set()
        while stack:
            table = stack.pop()
            for fk_meta in self._database.get_foreign_keys(table):
                dest = fk_meta.dest_table
                if dest not in seen:
                    seen.add(dest)
                    stack.append(dest)
                    accum.append(dest)
        return accum

    def __enter__(self):
        # The connection is opened by __init__, so re-use it.
        self.connect(reuse_if_open=True)
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if not self._database.is_closed():
            self.close()

    def query(self, sql, params=None):
        self.check_permission(QUERY)
        return self._database.execute_sql(sql, params)

    def transaction(self):
        return self._database.atomic()

    def _check_arguments(self, filename, file_obj, format, format_dict):
        if filename and file_obj:
            raise ValueError('file is over-specified. Please use either '
                             'filename or file_obj, but not both.')
        if not filename and not file_obj:
            raise ValueError('A filename or file-like object must be '
                             'specified.')
        if format not in format_dict:
            valid_formats = ', '.join(sorted(format_dict.keys()))
            raise ValueError('Unsupported format "%s". Use one of %s.' % (
                format, valid_formats))

    def freeze(self, query, format='csv', filename=None, file_obj=None,
               encoding='utf8', iso8601_datetimes=False, base64_bytes=False,
               **kwargs):
        self.check_permission(EXPORT)
        self._check_arguments(filename, file_obj, format, self._export_formats)
        if filename:
            # newline='' is required by the csv module, otherwise Windows
            # writes '\r\r\n' line endings (blank rows in Excel).
            file_obj = open(filename, 'w', encoding=encoding, newline='')

        exporter = self._export_formats[format](
            query,
            iso8601_datetimes=iso8601_datetimes,
            base64_bytes=base64_bytes)

        exporter.export(file_obj, **kwargs)

        if filename:
            file_obj.close()

    def thaw(self, table, format='csv', filename=None, file_obj=None,
             strict=False, encoding='utf8', iso8601_datetimes=False,
             base64_bytes=False, batch_size=DEFAULT_CHUNK_SIZE, **kwargs):
        self.check_permission(IMPORT)
        self._check_arguments(filename, file_obj, format, self._import_formats)
        if filename:
            file_obj = open(filename, 'r', encoding=encoding, newline='')

        importer = self._import_formats[format](
            self[table],
            strict=strict,
            iso8601_datetimes=iso8601_datetimes,
            base64_bytes=base64_bytes)
        _check_chunk_size(batch_size)
        importer.batch_size = batch_size

        count = importer.load(file_obj, **kwargs)

        if filename:
            file_obj.close()

        return count


class Table(object):
    def __init__(self, dataset, name, model_class):
        self.dataset = dataset
        self.name = name
        if model_class is None:
            model_class = self._create_model()
            model_class.create_table()
            self.dataset._models[name] = model_class

    @property
    def model_class(self):
        try:
            return self.dataset._models[self.name]
        except KeyError:
            raise TableNotFound('Table "%s" does not exist (it may have been '
                                'dropped).' % self.name)

    def _resolve_column(self, column):
        """Return the field name for ``column`` (case-insensitively on SQLite),
        or None if the table has no such column."""
        meta = self.model_class._meta
        name = self.dataset._find_name(column, list(meta.fields))
        if name is None:
            by_column = self.dataset._find_name(column, list(meta.columns))
            if by_column is not None:
                name = meta.columns[by_column].name
        return name

    def _unknown_column(self, column):
        msg = 'Table "%s" has no column "%s".' % (self.name, column)
        lower = column.lower()
        similar = [c for c in self.columns if c.lower() == lower]
        if similar:
            msg += ' Did you mean "%s"?' % similar[0]
        else:
            msg += ' Columns: %s.' % ', '.join(self.columns)
        return ColumnNotFound(msg)

    def _column_mapping(self, keys):
        """Map ``keys`` to existing column names where they match
        (case-insensitively on SQLite); unknown keys are new columns."""
        mapping = {}
        seen = {}
        for key in keys:
            name = self._resolve_column(key) or key
            lookup = (_ascii_lower(name) if self.dataset._case_insensitive
                      else name)
            if lookup in seen:
                raise ValueError('Columns "%s" and "%s" refer to the same '
                                 'column.' % (seen[lookup], key))
            seen[lookup] = key
            mapping[key] = name
        return mapping

    def _normalize_data(self, data):
        mapping = self._column_mapping(data)
        return dict((mapping[key], value) for key, value in data.items())

    def insert_many(self, rows, batch_size=DEFAULT_CHUNK_SIZE, atomic=True):
        """
        Insert many rows (any iterable of dicts, e.g. a generator) in batches.
        Much faster than calling insert() for each row. With ``atomic=True``
        (default) either all rows are inserted or none are; with
        ``atomic=False`` each batch is committed as it is written. Returns the
        number of rows inserted.
        """
        self.dataset.check_permission(WRITE)
        _check_chunk_size(batch_size)
        count = 0
        if atomic:
            with self.dataset.transaction():
                for batch in chunked(rows, batch_size):
                    count += self._insert_chunk(batch)
        else:
            for batch in chunked(rows, batch_size):
                with self.dataset.transaction():
                    count += self._insert_chunk(batch)
        return count

    def _insert_chunk(self, rows):
        # Internal: insert a list of dicts (no permission checks).
        mappings = {}
        new_columns = {}  # Spelling of each new column, by lookup key.
        existing = self.model_class._meta.fields
        case_insensitive = self.dataset._case_insensitive
        normalized = []
        for row in rows:
            keys = tuple(row)
            mapping = mappings.get(keys)
            if mapping is None:
                mapping = self._column_mapping(keys)
                # A new column spelled differently in different rows (e.g.
                # "score" and "SCORE" on SQLite) is a single column.
                for key, name in mapping.items():
                    if name not in existing:
                        lookup = _ascii_lower(name) if case_insensitive \
                            else name
                        mapping[key] = new_columns.setdefault(lookup, name)
                mappings[keys] = mapping
            normalized.append(dict((mapping[k], v) for k, v in row.items()))

        # Create any new columns, guessing their type from the first
        # non-NULL value.
        sample = {}
        for row in normalized:
            for key, value in row.items():
                if sample.get(key) is None:
                    sample[key] = value
        self._migrate_new_columns(sample)

        # Rows with different columns cannot share an INSERT (missing columns
        # must get their database default), so insert each run of
        # consecutive rows having the same columns together.
        model = self.model_class
        database = self.dataset._database
        limit = _max_variables(database)
        start = 0
        while start < len(normalized):
            keys = set(normalized[start])
            end = start + 1
            while end < len(normalized) and set(normalized[end]) == keys:
                end += 1
            group = normalized[start:end]
            if not keys:
                for _ in group:
                    model.insert().execute()
            elif isinstance(database, SqliteDatabase):
                # Values are converted exactly as peewee does.
                meta = model._meta
                fields = [meta.fields[key] for key in group[0]]
                _executemany(database, model, fields, [
                    [f.db_value(row[f.name]) for f in fields]
                    for row in group])
            else:
                per_statement = max(1, limit // len(keys))
                for part in chunked(group, per_statement):
                    model.insert_many(part).execute()
            start = end
        return len(normalized)

    def chunks(self, size=DEFAULT_CHUNK_SIZE, **query):
        """
        Iterate over the rows matching ``query`` (all rows by default) in
        chunks: lists of at most ``size`` dicts. Only one chunk is held in
        memory at a time, so this works for tables of any size.
        """
        self.dataset.check_permission(READ)
        _check_chunk_size(size)
        select = self._apply_where(self.model_class.select(), query)
        return _iter_chunks(select, self.model_class, size)

    def map_chunks(self, fn, size=DEFAULT_CHUNK_SIZE, workers=1,
                   executor='thread', **query):
        """
        Call ``fn(chunk)`` for each chunk of rows (see chunks()) and yield the
        results in order -- like PySpark's mapPartitions(). With ``workers >
        1`` chunks are processed in parallel:

        * ``executor='thread'``: best when ``fn`` waits on I/O or uses
          libraries that release the GIL (e.g. numpy, pandas).
        * ``executor='process'``: true parallelism for pure-Python,
          CPU-heavy ``fn``. ``fn`` must be a top-level (importable) function;
          on Windows the calling script needs ``if __name__ == '__main__':``.

        Rows are read by the calling thread; ``fn`` should only use the rows
        it is given (do database writes with the results, in the caller).
        """
        if not callable(fn):
            raise TypeError('fn must be callable.')
        if not isinstance(workers, int) or workers < 1:
            raise ValueError('workers must be a positive integer.')
        if executor not in ('thread', 'process'):
            raise ValueError('executor must be "thread" or "process".')
        if executor == 'process' and workers > 1:
            try:
                pickle.dumps(fn)
            except Exception:
                raise TypeError(
                    'fn cannot be sent to worker processes: with '
                    'executor="process", fn must be a function defined at the '
                    'top level of a module (not a lambda or nested '
                    'function). Alternatively use executor="thread".')
        chunks = self.chunks(size, **query)
        if workers == 1:
            return (fn(chunk) for chunk in chunks)
        return _parallel_map(fn, chunks, workers, executor)

    def __repr__(self):
        return '<Table: %s>' % self.name

    def __len__(self):
        return self.find().count()

    def __iter__(self):
        return iter(self.find().iterator())

    def _create_model(self):
        class Meta:
            table_name = self.name
        return type(
            str(self.name),
            (self.dataset._base_model,),
            {'Meta': Meta})

    def create_index(self, columns, unique=False):
        self.dataset.check_permission(SCHEMA)
        index = ModelIndex(self.model_class, columns, unique=unique)
        self.model_class.add_index(index)
        self.dataset._database.execute(index)

    def _guess_field_type(self, value):
        if isinstance(value, str):
            return TextField
        if isinstance(value, (datetime.date, datetime.datetime)):
            return DateTimeField
        elif value is True or value is False:
            return BooleanField
        elif isinstance(value, int):
            return IntegerField
        elif isinstance(value, float):
            return FloatField
        elif isinstance(value, Decimal):
            return DecimalField
        elif isinstance(value, (bytes, bytearray, memoryview)):
            return BlobField
        return TextField

    @property
    def columns(self):
        return [f.name for f in self.model_class._meta.sorted_fields]

    def _migrate_new_columns(self, data):
        new_keys = set(data) - set(self.model_class._meta.fields)
        new_keys -= set(self.model_class._meta.columns)
        if new_keys:
            self.dataset.check_permission(SCHEMA)
            operations = []
            for key in new_keys:
                field_class = self._guess_field_type(data[key])
                field = field_class(null=True)
                operations.append(
                    self.dataset._migrator.add_column(self.name, key, field))
                field.bind(self.model_class, key)

            migrate(*operations)

            self.dataset.update_cache(self.name)

    def __getitem__(self, item):
        self.dataset.check_permission(READ)
        try:
            return self.model_class[item]
        except self.model_class.DoesNotExist:
            pass

    def __setitem__(self, item, value):
        if not isinstance(value, dict):
            raise ValueError('Table.__setitem__() value must be a dict')
        self.dataset.check_permission(WRITE)

        pk = self.model_class._meta.primary_key
        value[pk.name] = item

        try:
            with self.dataset.transaction() as txn:
                self.insert(**value)
        except IntegrityError:
            self.dataset.update_cache(self.name)
            self.update(columns=[pk.name], **value)

    def __delitem__(self, item):
        pk = self.model_class._meta.primary_key
        self._delete({pk.name: item})

    def insert(self, **data):
        self.dataset.check_permission(WRITE)
        data = self._normalize_data(data)
        self._migrate_new_columns(data)
        return self.model_class.insert(**data).execute()

    def _apply_where(self, query, filters, conjunction=None):
        conjunction = conjunction or operator.and_
        if filters:
            fields = self.model_class._meta.fields
            expressions = []
            for column, value in filters.items():
                name = self._resolve_column(column)
                if name is None:
                    raise self._unknown_column(column)
                expressions.append(fields[name] == value)
            query = query.where(reduce(conjunction, expressions))
        return query

    def update(self, columns=None, conjunction=None, **data):
        self.dataset.check_permission(WRITE)
        data = self._normalize_data(data)
        self._migrate_new_columns(data)
        filters = {}
        if columns:
            for column in columns:
                filters[column] = data.pop(self._resolve_column(column) or
                                           column)

        return self._apply_where(
            self.model_class.update(**data),
            filters,
            conjunction).execute()

    def _query(self, **query):
        self.dataset.check_permission(READ)
        return self._apply_where(self.model_class.select(), query)

    def find(self, **query):
        return self._query(**query).dicts()

    def find_one(self, **query):
        return self.find(**query).get_or_none()

    def all(self):
        return self.find()

    def delete(self, **query):
        # Soft delete (recoverable) unless the recycle bin is disabled.
        return self._delete(query)

    def soft_delete(self, **query):
        if self.dataset._recycle_bin is None:
            raise ValueError('Soft delete is unavailable: the recycle bin is '
                             'disabled.')
        return self._delete(query)

    def hard_delete(self, **query):
        # Permanent: the rows are not stored in the recycle bin.
        return self._delete(query, hard=True)

    def _delete(self, filters, hard=False):
        self.dataset.check_permission(DELETE)
        if hard:
            self.dataset.check_permission(HARD_DELETE)
        model = self.model_class
        recycle_bin = self.dataset._recycle_bin
        if hard or recycle_bin is None:
            return self._apply_where(model.delete(), filters).execute()

        pk = model._meta.primary_key
        simple_pk = pk and not isinstance(pk, CompositeKey)
        item_id = None
        count = 0
        try:
            with self.dataset.transaction():
                # Process the matching rows chunk by chunk, so memory use
                # stays bounded however many rows are deleted.
                select = self._apply_where(model.select(), filters)
                for rows in _iter_chunks(select, model, DEFAULT_CHUNK_SIZE):
                    if item_id is None:
                        item_id = recycle_bin.create_item('rows', self.name)
                    # Store a copy first, so data is never lost if deleting
                    # fails.
                    recycle_bin.add_rows(item_id, rows)
                    if simple_pk:
                        # Delete exactly the rows that were copied.
                        ids = [row[pk.name] for row in rows]
                        for batch in chunked(ids, 500):
                            count += (model
                                      .delete()
                                      .where(pk.in_(batch))
                                      .execute())
                if item_id is None:
                    return 0
                if not simple_pk:
                    count = self._apply_where(model.delete(), filters).execute()
        except Exception:
            if item_id is not None:
                recycle_bin._discard_quietly(item_id)
            raise
        recycle_bin.purge_expired()
        return count

    def freeze(self, *args, **kwargs):
        return self.dataset.freeze(self.all(), *args, **kwargs)

    def thaw(self, *args, **kwargs):
        return self.dataset.thaw(self.name, *args, **kwargs)


class Exporter(object):
    def __init__(self, query, iso8601_datetimes=False, base64_bytes=False):
        self.query = query
        self.iso8601_datetimes = iso8601_datetimes
        self.base64_bytes = base64_bytes

    def _export_value(self, value):
        if isinstance(value, _datetime_types):
            return value.isoformat() if self.iso8601_datetimes else str(value)
        elif isinstance(value, (Decimal, uuid.UUID)):
            return str(value)
        elif isinstance(value, bytes):
            if self.base64_bytes:
                return base64.urlsafe_b64encode(value).decode('utf8')
            return value.hex()
        return value

    def export(self, file_obj):
        raise NotImplementedError


_datetime_types = (datetime.datetime, datetime.date, datetime.time)


class JSONExporter(Exporter):
    def _make_default(self):
        def default(o):
            value = self._export_value(o)
            if value is o:
                raise TypeError('Unable to serialize %r as JSON' % o)
            return value
        return default

    def export(self, file_obj, **kwargs):
        default = self._make_default()
        if kwargs.get('indent') is not None:
            # Pretty-printed output: serialize as one document.
            json.dump(list(self.query), file_obj, default=default, **kwargs)
            return

        # Stream one row at a time, producing the same output as
        # json.dump(list(rows)) without holding every row in memory.
        separator = kwargs.get('separators', (', ', ': '))[0]
        encoder_class = kwargs.pop('cls', None) or json.JSONEncoder
        encode = encoder_class(default=default, **kwargs).encode
        write = file_obj.write
        write('[')
        for i, row in enumerate(self.query.iterator()):
            if i:
                write(separator)
            write(encode(row))
        write(']')


class CSVExporter(Exporter):
    def export(self, file_obj, header=True, **kwargs):
        writer = csv.writer(file_obj, **kwargs)
        tuples = self.query.tuples().execute()
        tuples.initialize()
        if header and getattr(tuples, 'columns', None):
            writer.writerow(tuples.columns)
        # iterator() streams rows without caching them all in memory.
        for row in tuples.iterator():
            writer.writerow([self._export_value(value) for value in row])


class TSVExporter(CSVExporter):
    def export(self, file_obj, header=True, **kwargs):
        kwargs.setdefault('delimiter', '\t')
        return super(TSVExporter, self).export(file_obj, header, **kwargs)


class Importer(object):
    # Rows are inserted in batches of this size (set by DataSet.thaw()).
    batch_size = DEFAULT_CHUNK_SIZE

    def __init__(self, table, strict=False, iso8601_datetimes=False,
                 base64_bytes=False):
        self.table = table
        self.strict = strict
        self.iso8601_datetimes = iso8601_datetimes
        self.base64_bytes = base64_bytes

        model = self.table.model_class
        self.columns = dict(model._meta.columns)
        self.columns.update(model._meta.fields)

    def _import_value(self, field, value):
        if value is None:
            return value
        if isinstance(field, DateTimeField) and self.iso8601_datetimes:
            value = datetime.datetime.fromisoformat(value)
        elif isinstance(field, DateField) and self.iso8601_datetimes:
            value = datetime.date.fromisoformat(value)
        elif isinstance(field, BlobField):
            if self.base64_bytes:
                value = base64.urlsafe_b64decode(value.encode('utf8'))
            else:
                value = bytes.fromhex(value)
        return field.python_value(value)

    def load(self, file_obj):
        raise NotImplementedError

    def insert_rows(self, rows):
        # Insert an iterable of dicts in batches: either all rows are
        # imported or, if an error occurs, none are.
        return self.table.insert_many(rows, batch_size=self.batch_size)


class JSONImporter(Importer):
    def load(self, file_obj, **kwargs):
        data = json.load(file_obj, **kwargs)

        def rows():
            for row in data:
                obj = {}
                for key in row:
                    field = self.columns.get(key)
                    if field is not None:
                        obj[key] = self._import_value(field, row[key])
                    elif not self.strict:
                        obj[key] = row[key]
                if obj:
                    yield obj

        return self.insert_rows(rows())


class CSVImporter(Importer):
    def load(self, file_obj, header=True, **kwargs):
        count = 0
        reader = (row for row in csv.reader(file_obj, **kwargs) if row)

        header_fields = []
        if header:
            try:
                header_keys = next(reader)
            except StopIteration:
                return count

            for idx, key in enumerate(header_keys):
                if key in self.columns or not self.strict:
                    header_fields.append((idx, key, self.columns.get(key)))
        else:
            fields = self.table.model_class._meta.sorted_fields
            for idx, field in enumerate(fields):
                header_fields.append((idx, field.name, field))

        if not header_fields:
            return count

        def rows():
            for row in reader:
                obj = {}
                for idx, name, field in header_fields:
                    value = row[idx]
                    if field is None:
                        obj[name] = value
                        continue

                    # CSV has no null, treat empty as NULL for non-text
                    # fields.
                    if value == '' and not isinstance(field, _StringField):
                        value = None
                    elif isinstance(field, BooleanField):
                        value = value.lower() in ('1', 't', 'true', 'y', 'yes')
                    obj[field.name] = self._import_value(field, value)
                yield obj

        return self.insert_rows(rows())


class TSVImporter(CSVImporter):
    def load(self, file_obj, header=True, **kwargs):
        kwargs.setdefault('delimiter', '\t')
        return super(TSVImporter, self).load(file_obj, header, **kwargs)
