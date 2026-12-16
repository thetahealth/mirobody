"""Mirobody: the AI-native health data engine.

The public surface of a `pip install mirobody`, in three imports::

    from mirobody import resolve, resolve_reading   # ② Standardize, offline
    from mirobody.kernel.units import normalize_unit, unit_family
    from mirobody.kernel.lexical import normalize, word_tokens

    resolve("血红蛋白").loinc                        # -> "718-7", no key, no network

``resolve`` and the vocabulary modules need nothing but numpy. Reading a
document (:func:`mirobody.parse_file`) needs the extraction stack and one model
key: ``pip install 'mirobody[parse]'``. The HTTP/chat/MCP server is the Docker
application, not a library surface: ``git clone && ./deploy.sh``.

One folder per stage, on one shared library::

    kernel/        the library: vocabulary (resolver, units, lexical, bundle)
                   and the rules a reading obeys; stdlib + numpy
    collect/       ① Collect: files, devices and journals in, stored verbatim
    standardize/   ② Standardize: what a stored value means, coded and typed
    agent/         ③ Agent: answers from tools that query the standardized rows

**What is stable.** The names in ``__all__`` here, plus ``__all__`` in
:mod:`mirobody.kernel.resolver`, :mod:`mirobody.kernel.units`,
:mod:`mirobody.kernel.lexical` and :mod:`mirobody.kernel.bundle`. Everything
else: ``mirobody.standardize``, ``mirobody.collect``, ``mirobody.server``,
``mirobody.agent``, anything underscore-prefixed: is internal and moves
without notice.

:mod:`mirobody.kernel.bundle` is the build-time half of that surface: the axis
table and the alias sources, for tools that generate a seed or a corpus from
LOINC rather than asking for one answer. It is deliberately not re-exported
here, so ``import mirobody`` stays exactly as cheap as the paragraph below says.

Exports resolve lazily (PEP 562), and that is load-bearing rather than style:
``import mirobody`` must not import numpy, must not open the data bundle,
and must not drag in the extraction stack. Measured, it costs about as much as
``import json``.
"""

from typing import TYPE_CHECKING

#: name -> submodule it lives in
_EXPORTS = {
    "OfflineResolver": "kernel.resolver",
    "Resolution": "kernel.resolver",
    "get_resolver": "kernel.resolver",
    "resolve": "kernel.resolver",
    "resolve_reading": "kernel.resolver",
    "standardize_reading": "standardize.observation",
    "Reading": "documents.parse",
    "parse_file": "documents.parse",
}

__all__ = [*_EXPORTS, "BUNDLE_VERSION", "__version__"]

if TYPE_CHECKING:  # static analyzers resolve the real symbols
    from .documents.parse import Reading, parse_file
    from .kernel.resolver import OfflineResolver, Resolution, get_resolver, resolve, resolve_reading
    from .standardize.observation import standardize_reading

    BUNDLE_VERSION: str


def __getattr__(name: str):
    if name in _EXPORTS:
        import importlib

        return getattr(importlib.import_module(f".{_EXPORTS[name]}", __name__), name)
    if name == "BUNDLE_VERSION":
        # The corpus release the shipped bundle was cut from, e.g.
        # `loinc-2.83+2026.09.17-aacb2c715b56`. Deliberately not a module
        # constant: it reads a tar member, and `import mirobody` is meant to
        # be free.
        from .kernel.bundle import bundle_version

        return bundle_version()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(__all__)


# Version, resolved in this order:
#   1. importlib.metadata, once the package is installed (wheel or editable).
#   2. MIROBODY_VERSION, which CI exports from the git tag before
#      `python -m build`; the isolated build env has no installed metadata.
#   3. The literal below: this tree's version, which `pip install -e .`
#      bakes in. The release workflow refuses a tag that disagrees, and
#      `scripts/check_versions.py` fails CI when compose.yaml, server.json or
#      the Dockerfile name another version.
import importlib.metadata

try:
    __version__ = importlib.metadata.version("mirobody")
except importlib.metadata.PackageNotFoundError:
    import os
    __version__ = os.environ.get("MIROBODY_VERSION") or "1.6.6"
