import platform
import os
import sys
from setuptools import setup
from setuptools.command.build_ext import build_ext
from setuptools.extension import Extension
try:
    from setuptools.errors import CCompilerError
    from setuptools.errors import ExecError
    from setuptools.errors import PlatformError
except ImportError:
    from distutils.errors import CCompilerError
    from distutils.errors import DistutilsExecError as ExecError
    from distutils.errors import DistutilsPlatformError as PlatformError
try:
    from Cython.Build import cythonize
    cython_installed = True
except ImportError:
    cython_installed = False


if platform.python_implementation() != 'CPython':
    extension_support = False
elif os.environ.get('NO_SQLITE'):
    # Retain backward-compat for not building C extensions.
    extension_support = False
else:
    extension_support = True

if cython_installed:
    src_ext = '.pyx'
else:
    src_ext = '.c'
    cythonize = lambda obj: obj

if extension_support:
    sqlite_udf_module = Extension(
        'playhouse._sqlite_udf',
        ['playhouse/_sqlite_udf' + src_ext])
    ext_modules = cythonize([sqlite_udf_module])
else:
    ext_modules = []


# Errors raised when no working C compiler is available, e.g. on Windows
# without the "Microsoft C++ Build Tools" ("Microsoft Visual C++ 14.0 or
# greater is required").
_build_errors = (CCompilerError, ExecError, PlatformError, OSError)

_skip_warning = """
*******************************************************************************
WARNING: The optional C extension "%s" could not be built:

    %s

Peewee has been installed without it. Everything works except the optional
Sqlite C speedups (FTS ranking and fuzzy string-matching functions).

To build the extension, install a C compiler (on Windows: "Microsoft C++
Build Tools" from https://visualstudio.microsoft.com/visual-cpp-build-tools/,
selecting "Desktop development with C++"), then reinstall peewee. To skip
building it without this warning, set the environment variable NO_SQLITE=1.
*******************************************************************************
"""


class optional_build_ext(build_ext):
    """Build C extensions, but do not fail the install if they cannot be
    compiled -- they are optional speedups."""
    def initialize_options(self):
        build_ext.initialize_options(self)
        self._failed = []

    def run(self):
        try:
            build_ext.run(self)
        except _build_errors as exc:
            self._warn(', '.join(e.name for e in self.extensions), exc)
            self.extensions = []

    def build_extensions(self):
        self._failed = []
        build_ext.build_extensions(self)
        # Drop extensions that failed to build, so that later steps (e.g.
        # copying them into the source tree for editable installs, or listing
        # the build outputs) do not look for files that were never created.
        self.extensions = [e for e in self.extensions
                           if e not in self._failed]

    def build_extension(self, ext):
        try:
            build_ext.build_extension(self, ext)
        except _build_errors as exc:
            self._warn(ext.name, exc)
            self._failed.append(ext)

    def _warn(self, name, exc):
        sys.stderr.write(_skip_warning % (name, exc))


setup(
    name='peewee',
    packages=['playhouse', 'peewee-stubs'],
    py_modules=['peewee', 'pwiz'],
    package_data={'peewee-stubs': ['*.pyi']},
    ext_modules=ext_modules,
    cmdclass={'build_ext': optional_build_ext})
