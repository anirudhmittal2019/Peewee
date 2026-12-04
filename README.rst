.. image:: https://media.charlesleifer.com/blog/photos/peewee4-logo.png

peewee
======

Peewee is a simple and small ORM. It has few (but expressive) concepts, making
it easy to learn and intuitive to use.

Peewee is a single module with no required dependencies and has been running
production workloads of all sizes since 2010.

* a small, expressive ORM
* flexible query-builder that exposes full power of SQL
* supports sqlite, mysql, mariadb, postgresql
* `asyncio support <https://docs.peewee-orm.com/en/latest/peewee/asyncio.html>`__
  built on the standard async drivers (aiosqlite, asyncpg, aiomysql)
* `schema migrations <https://docs.peewee-orm.com/en/latest/peewee/db_tools.html#migration-runner>`__
  with diff-based generation (``pwmigrate``)
* tons of extensions
* use with `flask <https://docs.peewee-orm.com/en/latest/peewee/framework_integration.html#flask>`__,
  `fastapi <https://docs.peewee-orm.com/en/latest/peewee/framework_integration.html#fastapi>`__,
  `pydantic <https://docs.peewee-orm.com/en/latest/peewee/orm_utils.html#module-playhouse.pydantic_utils>`__, and
  `more <https://docs.peewee-orm.com/en/latest/peewee/framework_integration.html>`__.

New to peewee? These may help:

* `Quickstart <https://docs.peewee-orm.com/en/latest/peewee/quickstart.html#quickstart>`_
* `Example twitter app <https://docs.peewee-orm.com/en/latest/peewee/example.html#example>`_
* `Using peewee interactively <https://docs.peewee-orm.com/en/latest/peewee/interactive.html#interactive>`_
* `Models and fields <http://docs.peewee-orm.com/en/latest/peewee/models.html>`_
* `Querying <http://docs.peewee-orm.com/en/latest/peewee/querying.html>`_
* `Relationships and joins <http://docs.peewee-orm.com/en/latest/peewee/relationships.html>`_
* `Extensive library of SQL / Peewee examples <https://docs.peewee-orm.com/en/latest/peewee/query_library.html#query-library>`_
* `Flask setup <https://docs.peewee-orm.com/en/latest/peewee/framework_integration.html#flask>`_
  or `FastAPI setup <https://docs.peewee-orm.com/en/latest/peewee/framework_integration.html#fastapi>`_

Installation:

.. code-block:: console

    pip install peewee

Sqlite comes built-in provided by the standard-lib ``sqlite3`` module. Other
backends can be installed using the following instead:

.. code-block:: console

    pip install peewee[mysql]  # Install peewee with pymysql.
    pip install peewee[postgres]  # Install peewee with psycopg2.
    pip install peewee[psycopg3]  # Install peewee with psycopg3.

    # AsyncIO implementations.
    pip install peewee[aiosqlite]  # Install peewee with aiosqlite.
    pip install peewee[aiomysql]  # Install peewee with aiomysql.
    pip install peewee[asyncpg]  # Install peewee with asyncpg.

What's new in this fork: DataSet extensions
-------------------------------------------

This fork extends ``playhouse.dataset`` -- the dict-style ``DataSet`` API for
loading, working with and exporting data -- for several users working on large
amounts of data. Existing ``DataSet`` code keeps working: roles are only
enforced once the first user has been created.

======================== =====================================================
Feature                  What it does
======================== =====================================================
Users and roles          ``admin``, ``manager`` and ``worker`` roles. Users log
                         in before reading, exporting or changing data.
                         Passwords are stored as salted PBKDF2 hashes.
Recycle bin              Deleted rows and dropped tables are moved to a
                         separate recycle-bin database. They can be restored
                         for 30 days (configurable), then are purged
                         automatically.
Soft and hard delete     ``delete()`` / ``soft_delete()`` / ``drop_table()``
                         can be undone; ``hard_delete()`` and
                         ``drop_table(name, hard=True)`` are permanent (admin
                         only) and keep the recycle bin small.
Chunked processing       ``insert_many()``, ``chunks()`` and ``map_chunks()``
                         (parallel, like PySpark's ``mapPartitions()``) work
                         on tables of any size with constant memory.
Faster import and export ``thaw()`` inserts in batches (about 75x faster) and
                         is all-or-nothing; ``freeze()`` streams its output.
======================== =====================================================

What each role can do:

============ ==== ===== ====== ====== ====== ============= ========= ===========
Role         read write export import delete restore rows  tables,   hard delete,
                                      (soft)               raw SQL   users, purge
============ ==== ===== ====== ====== ====== ============= ========= ===========
``admin``    yes  yes   yes    yes    yes    yes           yes       yes
``manager``  yes  yes   yes    yes    yes    yes           no        no
``worker``   yes  yes   yes    no     no     no            no        no
============ ==== ===== ====== ====== ====== ============= ========= ===========

Quick start -- save as ``quickstart.py`` and run ``python quickstart.py``
(it is Python code: do not paste it into PowerShell or cmd):

.. code-block:: python

    import os
    from playhouse.dataset import DataSet, ADMIN, WORKER

    # Demo only: start fresh on every run (the first user can be created once).
    for name in ('shop.db', 'shop_recycle_bin.db', 'orders.csv'):
        if os.path.exists(name):
            os.remove(name)

    db = DataSet('sqlite:///shop.db')                 # Deleted data: shop_recycle_bin.db
    db.create_user('alice', 'alice-pw', role=ADMIN)   # The first user is an admin.
    db.login('alice', 'alice-pw')
    db.create_user('carol', 'carol-pw', role=WORKER)

    orders = db['orders']
    orders.insert_many({'item': 'item %d' % i, 'qty': i % 10} for i in range(10000))

    # Work on the data in chunks: only one chunk is in memory at a time.
    for chunk in orders.chunks(1000, qty=0):
        print('%d rows with qty=0 in this chunk' % len(chunk))

    db.freeze(orders.all(), format='csv', filename='orders.csv')   # Export.
    print('soft deleted:', orders.delete(qty=0))                     # Restorable.
    item = db.recycle_bin.items()[0]
    print('restored:', db.restore(item.id))
    print('hard deleted:', orders.hard_delete(qty=9))                # Permanent.
    db.close()

Runnable demos (run from the project folder):

.. code-block:: console

    python examples/dataset_roles.py        # What each role may do.
    python examples/dataset_recycle_bin.py  # Soft/hard delete, restore, expiry.
    python examples/dataset_big_data.py     # Chunks, parallel processing, speed.

Full documentation: the *DataSet* section of ``docs/peewee/orm_utils.rst``
("Large tables", "Users and roles", "Recycle bin").

Installing on Windows
^^^^^^^^^^^^^^^^^^^^^

``pip install .`` works without a C compiler. The optional Sqlite C extension
(``playhouse._sqlite_udf``) is skipped with a warning if "Microsoft C++ Build
Tools" are not installed -- they are separate from Visual Studio Code.
To skip it silently: ``$env:NO_SQLITE = "1"; pip install .`` (PowerShell).

Performance
^^^^^^^^^^^

Measured with Sqlite on a 4-core Linux machine:

========================================= =============== ==================
Operation                                 Before          After
========================================= =============== ==================
Import 20,000 CSV rows (``thaw()``)       104 s           1.4 s
Restore 6,655 deleted rows                4.6 s           0.75 s
Memory used by a 20,000 row export        8-12 MB         ~0.2 MB
Import 1,000,000 rows                     ~1.5 h (est.)   48 s, < 6 MB
CPU-heavy Python work, 4 processes        1x              ~3.3x faster
========================================= =============== ==================

Tips: use ``insert_many()`` (or ``with db.transaction():``) instead of
``insert()`` in a loop; let SQL aggregate (``GROUP BY``) instead of Python;
use ``map_chunks(..., executor='process')`` only for CPU-heavy Python code.

Bug fixes
^^^^^^^^^

* The project archive stored files with backslashes in their names (e.g.
  ``playhouse\dataset.py``), so it could not be imported on Linux and failed
  to extract on Windows (*"There is already a folder with the same name ...
  _themes"*). Files are now in real folders.
* ``pip install`` failed on Windows without a C compiler
  (*"Microsoft Visual C++ 14.0 or greater is required"*).
* CSV exports written on Windows had a blank line between every row.
* ``with DataSet(...) as db:`` raised *"Connection already opened"*.
* Sqlite: using a table name with different letter case (``db['ORDERS']``)
  deleted rows without saving them to the recycle bin, and could bypass the
  protection of the users table (locking everyone out).
* Inserting binary data into a new column failed (it was created as TEXT).
* Clear ``TableNotFound`` / ``ColumnNotFound`` errors instead of ``KeyError``.

Behaviour changes
^^^^^^^^^^^^^^^^^

* ``delete()``, ``del table[id]`` and ``drop_table()`` are soft deletes: the
  data is kept in ``<database>_recycle_bin.db``. Pass ``recycle_bin=False`` to
  ``DataSet()`` for permanent deletes.
* ``thaw()`` is all-or-nothing: if a row fails, no rows are imported.
* On Sqlite, ``DataSet`` table and column names are case-insensitive (A-Z),
  like Sqlite itself.
* ``TableNotFound`` / ``ColumnNotFound`` subclass ``KeyError`` and
  ``ValueError``, so existing error handling keeps working.

Testing
^^^^^^^

.. code-block:: console

    python runtests.py dataset   # DataSet tests (112), incl. all new features.
    python runtests.py           # Full suite.

The new features are covered by tests for roles, recycle bin, soft/hard
delete, edge cases (missing data or tables, letter case), chunked processing,
memory use and failure handling. They run on Sqlite. Windows behaviour was
simulated (CSV line endings, process start-up), not tested on Windows itself.

Known limitations and roadmap
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

High priority:

1. **Postgres: restoring a dropped table breaks new inserts.** The table's ID
   sequence restarts at 1 while restored rows keep their IDs, so inserts fail
   with *"duplicate key"*. ``CHECK`` constraints are also lost (outside Sqlite
   tables are re-created from the introspected schema).
2. **Roles are not a security boundary.** ``table.model_class``,
   ``db._database`` or opening the file directly skip all checks -- e.g. a
   worker can run ``orders.model_class.delete().execute()``, which deletes
   permanently without using the recycle bin. Use database-level users and
   permissions (e.g. Postgres ``GRANT``) for untrusted users.
3. **Sqlite locking during large writes.** While a big import commits, other
   users can neither read nor write (*"database is locked"*). Planned: WAL
   journal mode and an option to commit imports in chunks.
4. **Not tested on Windows, Postgres or MySQL.** CI runs on Linux and the new
   DataSet tests use Sqlite only.

Medium priority:

5. Only deletes can be undone: ``update()`` changes are permanent and there is
   no history of who changed what (only ``deleted_by`` is recorded).
6. Authentication: no password rules, no lockout after failed logins, no
   session expiry; role changes do not reach sessions that are already open.
   If the users table is emptied outside ``DataSet``, the database stays
   locked with no recovery command.
7. JSON imports read the whole file into memory (about 8x the file size). A
   streaming format (JSON Lines) is planned.
8. A soft delete inside a transaction that is later rolled back leaves a stale
   copy in the recycle bin (restoring it fails safely; it expires after 30
   days).
9. Long imports have no progress reporting and cannot be resumed; there is no
   bulk ``update_many()``.
10. ``map_chunks()`` workers only compute: writes happen in the caller. With
    ``executor='process'`` the function must be defined at module level, and
    process start-up is slow on Windows.

Low priority:

11. ``db['typo']`` creates an empty table (existing ``DataSet`` behaviour).
12. Recycle bin: expired items are purged only when a ``DataSet`` is opened or
    something is deleted; no size limit; times are in UTC.
13. Raw SQL (``db.query()``, admin only) bypasses the recycle bin.
14. Packaging: still named ``peewee`` 4.5.3 (clashes with the upstream PyPI
    package); ``CHANGELOG.md`` is not updated; no type stubs for
    ``playhouse.dataset``.
15. No graphical or command-line interface: everything is done from Python.

Examples
--------

Defining models is similar to Django or SQLAlchemy:

.. code-block:: python

    from peewee import *
    import datetime


    db = SqliteDatabase('my_database.db')

    class BaseModel(Model):
        class Meta:
            database = db

    class User(BaseModel):
        username = CharField(unique=True)

    class Tweet(BaseModel):
        user = ForeignKeyField(User, backref='tweets')
        message = TextField()
        created_date = DateTimeField(default=datetime.datetime.now)
        is_published = BooleanField(default=True)

Connect to the database and create tables:

.. code-block:: python

    db.connect()
    db.create_tables([User, Tweet])

Create a few rows:

.. code-block:: python

    charlie = User.create(username='charlie')
    huey = User(username='huey')
    huey.save()

    # No need to set `is_published` or `created_date` since they
    # will just use the default values we specified.
    Tweet.create(user=charlie, message='My first tweet')

Queries are expressive and composable:

.. code-block:: python

    # A simple query selecting a user.
    User.get(User.username == 'charlie')

    # Get tweets created by one of several users.
    usernames = ['charlie', 'huey', 'mickey']
    users = User.select().where(User.username.in_(usernames))
    tweets = Tweet.select().where(Tweet.user.in_(users))

    # We could accomplish the same using a JOIN:
    tweets = (Tweet
              .select()
              .join(User)
              .where(User.username.in_(usernames)))

    # How many tweets were published today?
    tweets_today = (Tweet
                    .select()
                    .where(
                        (Tweet.created_date >= datetime.date.today()) &
                        (Tweet.is_published == True))
                    .count())

    # Paginate the user table and show me page 3 (users 41-60).
    User.select().order_by(User.username).paginate(3, 20)

    # Order users by the number of tweets they've created:
    tweet_ct = fn.Count(Tweet.id)
    users = (User
             .select(User, tweet_ct.alias('ct'))
             .join(Tweet, JOIN.LEFT_OUTER)
             .group_by(User)
             .order_by(tweet_ct.desc()))

    # Do an atomic update (for illustrative purposes only, imagine a simple
    # table for tracking a "count" associated with each URL). We don't want to
    # naively get the save in two separate steps since this is prone to race
    # conditions.
    Counter.update(count=Counter.count + 1).where(Counter.url == request.url).execute()

Check out the `example twitter app <http://docs.peewee-orm.com/en/latest/peewee/example.html>`_.

Asyncio
-------

.. code-block:: python

    import asyncio
    from peewee import *
    from playhouse.pwasyncio import AsyncPostgresqlDatabase

    db = AsyncPostgresqlDatabase('my_app')

    class User(db.Model):
        username = CharField(unique=True)

    class Tweet(db.Model):
        user = ForeignKeyField(User, backref='tweets')
        message = TextField()

    async def main():
        async with db:
            await db.acreate_tables([User, Tweet])

            # Queries are awaited on the event loop using asyncpg.
            huey = await User.acreate(username='huey')
            tweet = await Tweet.acreate(user=huey, message='meow')

            async with db.atomic():
                tweet.message = 'purr'
                await tweet.asave()

            # Create a query - nothing is executed yet.
            query = Tweet.select(Tweet, User).join(User)

            # Execute and buffer the results.
            tweets = await query.aexecute()  # Or: await db.list(query)
            for tweet in tweets:
                print(tweet.user.username, '->', tweet.message)

            # Streaming results via server-side cursor.
            async for tweet in db.iterate(query):
                print(tweet.user.username, '->', tweet.message)

        await db.close_pool()

    asyncio.run(main())

See the `asyncio docs <https://docs.peewee-orm.com/en/latest/peewee/asyncio.html>`_
for details.

Learning more
-------------

Check the `documentation <http://docs.peewee-orm.com/>`_ for more examples.

Specific question? Come hang out in the #peewee channel on irc.libera.chat, or post to the mailing list, http://groups.google.com/group/peewee-orm . If you would like to report a bug, `create a new issue <https://github.com/coleifer/peewee/issues/new>`_ on GitHub.

Still want more info?
---------------------

.. image:: https://media.charlesleifer.com/blog/photos/wat.jpg

I've written a number of blog posts about building applications and web-services with peewee (and usually Flask). If you'd like to see some real-life applications that use peewee, the following resources may be useful:

* `Building a note-taking app with Flask and Peewee <https://charlesleifer.com/blog/saturday-morning-hack-a-little-note-taking-app-with-flask/>`_ as well as `Part 2 <https://charlesleifer.com/blog/saturday-morning-hacks-revisiting-the-notes-app/>`_ and `Part 3 <https://charlesleifer.com/blog/saturday-morning-hacks-adding-full-text-search-to-the-flask-note-taking-app/>`_.
* `Analytics web service built with Flask and Peewee <https://charlesleifer.com/blog/saturday-morning-hacks-building-an-analytics-app-with-flask/>`_.
* `Personalized news digest (with a boolean query parser!) <https://charlesleifer.com/blog/saturday-morning-hack-personalized-news-digest-with-boolean-query-parser/>`_.
* `Structuring Flask apps with Peewee <https://charlesleifer.com/blog/structuring-flask-apps-a-how-to-for-those-coming-from-django/>`_.
* `Creating a lastpass clone with Flask and Peewee <https://charlesleifer.com/blog/creating-a-personal-password-manager/>`_.
* `Creating a bookmarking web-service that takes screenshots of your bookmarks <https://charlesleifer.com/blog/building-bookmarking-service-python-and-phantomjs/>`_.
* `Building a pastebin, wiki and a bookmarking service using Flask and Peewee <https://charlesleifer.com/blog/dont-sweat-small-stuff-use-flask-blueprints/>`_.
* `Encrypted databases with Python and SQLCipher <https://charlesleifer.com/blog/encrypted-sqlite-databases-with-python-and-sqlcipher/>`_.
* `Dear Diary: An Encrypted, Command-Line Diary with Peewee <https://charlesleifer.com/blog/dear-diary-an-encrypted-command-line-diary-with-python/>`_.
