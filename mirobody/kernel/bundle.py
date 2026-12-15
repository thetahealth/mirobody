"""Read the shipped terminology bundle: ``mirobody/res/loinc/fhir_loinc_bundle.tar.gz``.

The bundle is a single tarball holding every static LOINC-derived lookup the
resolver needs::

    fhir_loinc_bundle.tar.gz
    ├── VERSION                              # loinc-<release>+<date>-<digest>
    ├── NOTICE                               # the LOINC copyright notice, per its licence
    ├── axis_fields.bin + axis_index.npz     # AXIS_FIELDS values per code, plus sort orders
    ├── corpus_names.bin + corpus_names.npz  # LONG_COMMON_NAME per code, same row order
    ├── alias_keys.bin + alias_index.npz     # folded designation -> rows (CSR postings)
    ├── loinc_rank_bonus.npy                 # row-aligned commonness prior
    ├── loinc_skip.txt                       # ACTIVE codes the cut leaves out
    └── loinc_units.tsv                      # EXAMPLE_UCUM_UNITS per code

Each table is one blob plus an offset array, so a lookup slices bytes and
allocates nothing per entry. `standardize_build/build_bundle.py` mints them all
from one LOINC release in one pass, outside the package: that release is
licensed per user (see LICENSE-3RD-PARTY), so the script that reads it does not
ship. Everything needed to CONSUME the bundle does.

Two readers use this module. :mod:`mirobody.kernel.resolver` answers "which
LOINC code is this term". A build-time tool that generates a seed, a corpus or
an embedding index from LOINC needs the axis table itself and the alias
sources in their precedence order; ``__all__`` is that tool's stable surface,
and everything else here may change shape:

    from mirobody.kernel.bundle import bundle_version, load_axis

    axis, by_code, by_name = load_axis()
    assert bundle_version().startswith("loinc-2.83+")

* :func:`load_axis` reads ``axis_fields.bin`` / ``axis_index.npz``: one row per
  code, with LOINC_NUM, COMPONENT, PROPERTY, SCALE_TYP, SYSTEM, METHOD_TYP,
  LONG_COMMON_NAME, TIME_ASPCT and CLASS (``AXIS_*`` name the fields).
* the alias sources are loose files under ``res/loinc/aliases_src/``, not bundle
  members, and the resolver reads them on every load, so they ship too.

An installed package carries the same members a checkout does:
``scripts/build_backend.py`` repacks the wheel's copy down to the runtime
members, which since 1.5.0 are all of them, and ``scripts/check_wheel_data.py``
enforces both directions. What neither carries is the rest of the LOINC
release: ``CLASSTYPE``, ``STATUS`` and every code the cut leaves out
(``loinc_skip.txt`` lists the ACTIVE ones). A tool that needs those reads the
licensed release at build time and vendors what it derives;
:func:`bundle_version` lets it assert that the vendored artifact and the
installed package came from one corpus.
"""

from __future__ import annotations

import logging
import os
import tarfile
from collections.abc import Callable, Iterable
from functools import lru_cache
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import numpy as np

    from ._strtab import FieldTable

__all__ = [
    "ALIAS_SRC_DIR",
    "BUNDLE_PATH",
    "RES_DIR",
    "alias_source_files",
    "bundle_version",
    "is_lfs_pointer",
    "list_members",
    "load_alias_sources",
    "load_axis",
    "read_member",
]

logger = logging.getLogger(__name__)

#: ``mirobody/res/``: the package's data directory, beside ``kernel/``.
RES_DIR = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), os.pardir, "res"))

BUNDLE_BASENAME = "fhir_loinc_bundle.tar.gz"
#: `res/` groups by vocabulary since 1.5.1; see `res/README.md`.
BUNDLE_PATH = os.path.join(RES_DIR, "loinc", BUNDLE_BASENAME)

#: Member holding the corpus release string. Read via :func:`bundle_version`.
VERSION_MEMBER = "VERSION"


def read_member(name: str, *, bundle_path: str | None = None) -> bytes | None:
    """Return the bytes of a member in the LOINC bundle, or None if missing.

    *bundle_path* overrides the default location: used when the runtime cache
    is loaded from a non-default ``res/`` directory.
    """
    return read_member_from(name, bundle_path or BUNDLE_PATH)


@lru_cache(maxsize=4)
def bundle_version(*, bundle_path: str | None = None) -> str:
    """The corpus release this bundle was cut from, e.g.
    ``loinc-2.83+2026.09.17-aacb2c715b56``.

    Empty string when the bundle predates the VERSION member or is absent.

    This exists because the package version and the corpus version are
    different facts that used to be conflated. A consumer generating a seed
    from the bundle at build time and pinning the package at runtime has no way
    to assert the two came from the same release unless the corpus says so
    itself; ``mirobody==1.2.2`` did not.
    """
    raw = read_member(VERSION_MEMBER, bundle_path=bundle_path)
    return raw.decode("utf-8").strip() if raw else ""


def is_lfs_pointer(path: str) -> bool:
    """True when the file at *path* is a Git LFS pointer stub, not real data.

    A clone made without git-lfs leaves ~130 bytes of text where the tar.gz
    should be; feeding that to tarfile produced a screenful of traceback before
    the one line that mattered. Naming the stub is the whole fix.
    """
    try:
        with open(path, "rb") as fh:
            return fh.read(24).startswith(b"version https://git-lfs")
    except OSError:
        return False


def _log_lfs_stub() -> None:
    # No path in the line: a clone made without git-lfs is the cause, and the
    # fix is the same wherever the clone is.
    logger.error("the LOINC data bundle is a Git LFS pointer stub, not the data: run `git lfs pull`")


def read_member_from(name: str, path: str) -> bytes | None:
    if not os.path.isfile(path):
        return None
    if is_lfs_pointer(path):
        _log_lfs_stub()
        return None
    try:
        with tarfile.open(path, "r:gz") as tf:
            try:
                f = tf.extractfile(name)
            except KeyError:
                return None
            if f is None:
                return None
            return f.read()
    except Exception as e:
        from .ops import is_driver_exception

        logger.error("bundle member read failed: error_type=%s", type(e).__name__,
                     exc_info=not is_driver_exception(e))
        return None


def read_members(names: Iterable[str], *, bundle_path: str | None = None) -> dict[str, bytes]:
    """Read several members in ONE pass over the tarball.

    `read_member` opens, gunzips and streams the whole archive per call, so
    loading the resolver a member at a time re-inflated the archive once per
    member: 1.7 s for six members of the 40 MB 1.4.x bundle, against 0.6 s for
    one pass. Missing members are simply absent from the result; the caller
    says what that means.
    """
    path = bundle_path or BUNDLE_PATH
    wanted = set(names)
    out: dict[str, bytes] = {}
    if not os.path.isfile(path):
        return out
    if is_lfs_pointer(path):
        _log_lfs_stub()
        return out
    try:
        with tarfile.open(path, "r:gz") as tf:
            for m in tf:
                if m.name in wanted and m.isfile():
                    f = tf.extractfile(m)
                    if f is not None:
                        out[m.name] = f.read()
                    if len(out) == len(wanted):
                        break
    except Exception as e:
        from .ops import is_driver_exception

        logger.error("bundle read failed: error_type=%s", type(e).__name__,
                     exc_info=not is_driver_exception(e))
    return out


def list_members(*, bundle_path: str | None = None) -> list[str]:
    """Return all member names in the bundle (or [] if absent)."""
    path = bundle_path or BUNDLE_PATH
    if not os.path.isfile(path) or is_lfs_pointer(path):
        return []
    try:
        with tarfile.open(path, "r:gz") as tf:
            return [m.name for m in tf.getmembers()]
    except Exception as e:
        from .ops import is_driver_exception

        logger.error("bundle listing failed: error_type=%s", type(e).__name__,
                     exc_info=not is_driver_exception(e))
        return []


# ── the axis table ───────────────────────────────────────────────────────────

AXIS_BLOB_MEMBER = "axis_fields.bin"
AXIS_INDEX_MEMBER = "axis_index.npz"
#: Field positions inside `axis_fields.bin`, row-major. 7 is the analyte HEAD
#: (COMPONENT with any `^challenge` suffix stripped, folded) and 8 the folded
#: LONG_COMMON_NAME; both are stored rather than derived because the split and
#: the fold have to happen in that order on the RAW value.
AXIS_CODE, AXIS_COMPONENT, AXIS_PROPERTY, AXIS_SCALE = 0, 1, 2, 3
AXIS_SYSTEM, AXIS_METHOD, AXIS_LCN, AXIS_ANALYTE, AXIS_FOLDED_LCN = 4, 5, 6, 7, 8
#: 9 and 10 arrived with the 1.5.0 cut: TIME_ASPCT is the sixth axis a
#: series key needs, CLASS is what the gate reads. Both verbatim.
AXIS_TIME, AXIS_CLASS = 9, 10
AXIS_FIELDS = 11


def load_axis(
    *, bundle_path: str | None = None, members: dict[str, bytes] | None = None,
) -> tuple[FieldTable, np.ndarray, np.ndarray]:
    """The LOINC axis table as ``(FieldTable, order_by_code, order_by_name)``.

    The one reader of the table, for the resolver and build-time tools alike.
    """
    from ._strtab import FieldTable

    # *members* is a batch already read by `read_members`; without it this
    # opens and gunzips the whole tarball twice, which is both slower and (the
    # part that surprised) heavier, because the caller's copy of the same blob
    # becomes garbage the allocator keeps. Measured at +19 MB and +0.3 s.
    if members is not None:
        blob, index = members.get(AXIS_BLOB_MEMBER), members.get(AXIS_INDEX_MEMBER)
    else:
        blob = read_member(AXIS_BLOB_MEMBER, bundle_path=bundle_path)
        index = read_member(AXIS_INDEX_MEMBER, bundle_path=bundle_path)
    if blob is None or index is None:
        raise RuntimeError(
            f"{AXIS_BLOB_MEMBER} / {AXIS_INDEX_MEMBER} not found in "
            f"{bundle_path or BUNDLE_PATH}. Run `git lfs pull` for the data "
            "bundles; if the bundle predates 1.3.0, rebuild the runtime index "
            "with `python -m standardize_build.build_bundle --loinc <release>`."
        )
    import io

    import numpy as np

    with np.load(io.BytesIO(index)) as z:
        off, order_code, order_name = z["off"], z["order_code"], z["order_name"]
    return FieldTable(blob, off, AXIS_FIELDS), order_code, order_name


# Alias sources: ``res/loinc/aliases_src/zh.tsv`` (claimed LOINC variant-derived,
# see LICENSE-3RD-PARTY), ``{lang}_curated.tsv`` and
# ``res/loinc/resolver_overrides.tsv``, loose files rather than bundle members.
# Byte-identical copies used to live in the tarball too, and the two drifted:
# four rows added to ``zh_curated.tsv`` were live for the resolver and
# invisible to the build. The tarball members are gone; this is the one
# reader. Other languages resolve through the release's own variants, which
# the alias index is built from.

ALIAS_SRC_DIR = os.path.join(RES_DIR, "loinc", "aliases_src")
OVERRIDES_PATH = os.path.join(RES_DIR, "loinc", "resolver_overrides.tsv")


def alias_source_files(*, include_overrides: bool = True) -> list[str]:
    """Alias TSVs in precedence order; earlier files win.

    Overrides first, then the curated corrections, then the machine-derived
    per-language files. Plain ``sorted()`` put ``zh.tsv`` before
    ``zh_curated.tsv``, which silently discarded curated rows: adding the right
    row changed nothing.
    """
    files = [OVERRIDES_PATH] if include_overrides and os.path.isfile(OVERRIDES_PATH) else []
    if include_overrides and not files:
        # Every row there is a documented wrong answer; without them `HRV`
        # resolves to 40991-2, a rhinovirus RNA test, and nothing said so.
        logger.warning("resolver overrides missing: answers fall back to the index alone")
    if os.path.isdir(ALIAS_SRC_DIR):
        names = [fn for fn in os.listdir(ALIAS_SRC_DIR) if fn.endswith(".tsv")]
        files += [
            os.path.join(ALIAS_SRC_DIR, fn)
            for fn in sorted(names, key=lambda n: (0 if "_curated" in n else 1, n))
        ]
    return files


def load_alias_sources(
    *, include_overrides: bool = True, fold: Callable[[str], str] | None = None,
) -> dict[str, str]:
    """Merge every alias TSV into one ``term -> target`` dict, first file wins.

    *fold* normalizes the key; the resolver passes
    :func:`mirobody.kernel.lexical.index_fold` so the keys match the index, and the
    lexicon build passes nothing when it wants the surfaces as written.
    """
    out: dict[str, str] = {}
    for path in alias_source_files(include_overrides=include_overrides):
        try:
            with open(path, encoding="utf-8") as f:
                for line in f:
                    if line.startswith("#"):
                        continue
                    parts = line.rstrip("\n").split("\t")
                    if len(parts) == 2 and parts[0] and parts[1]:
                        out.setdefault(fold(parts[0]) if fold else parts[0], parts[1])
        except OSError as e:
            logger.error("alias source read failed: error_type=%s", type(e).__name__, exc_info=True)
    return out
