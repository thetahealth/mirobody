"""Resolving a configured plugin directory to something importable.

Three loaders, for MCP tools (`mcp/tool.py`), the agent (`agent/registry.py`)
and background tasks (`task/loader.py`), each took a directory string from
config and turned it into module names the same way, and each carried the same
two defects:

1. **Path spelling decided whether the directory worked at all.** The rule was
   `directory.replace(os.sep, ".")`, guarded by
   `removeprefix(os.getcwd())`. That strips the CWD prefix only when the string
   literally starts with it, so on macOS (where `/tmp` is a symlink to
   `/private/tmp` and `os.getcwd()` reports the real path) the SAME directory
   loaded one tool spelled `mytools` and zero spelled `/tmp/toolhost/mytools`.
   Any directory outside the tree failed outright with a warning nobody reads.
   The README tells users to "add your own directory" to `MCP_TOOL_DIRS`; that
   promise held only for directories that happened to double as importable
   dotted packages.

2. **No fallback when the dotted name is not importable.** A real directory on
   disk that is not on `sys.path` produced one warning per file and no tools.

Both are fixed by deciding once, here: a directory that IS an importable
package keeps package semantics (so its modules may use relative imports); any
other directory is loaded file by file, which is exactly the shape the docs
describe for a plugin ("a tool is a plain Python function" in one `.py`).

## Entry points

Directory scanning is for a deployment that drops a file into a folder. A
plugin that is `pip install`ed has no folder to point at, so the same three
loaders also read `importlib.metadata` entry points:

    [project.entry-points."mirobody.providers"]   # a module with a BasePullProvider subclass
    fitbit = "mirobody_fitbit.provider"
    [project.entry-points."mirobody.tools"]       # a module with tool classes
    labs = "mirobody_fitbit.tools"
    [project.entry-points."mirobody.agents"]      # a module with ONE agent class (replaces the shipped one)
    mine = "my_harness.agent"

The value is a MODULE, not an object: every loader already knows how to read
a module, so an entry point is just one more place a module comes from. See
`examples/mirobody_example_plugin/` for a complete installable example.

Not merged with the provider loader in `collect/providers/_platform/platform.py`:
that one discovers `mirobody_<slug>/provider_<slug>.py` SUBDIRECTORIES, not
flat files, and its packaged branch must import by real dotted path for the
same relative-import reason (see `test_provider_loading.py`). Same disease,
different anatomy; folding them together would fit neither.
"""

from __future__ import annotations

import importlib
import importlib.util
import logging
import os
import sys
from importlib.metadata import entry_points
from types import ModuleType

logger = logging.getLogger(__name__)

#: The entry-point groups the three loaders read.
GROUP_PROVIDERS = "mirobody.providers"
GROUP_TOOLS = "mirobody.tools"
GROUP_AGENTS = "mirobody.agents"


def entry_point_modules(group: str) -> list[ModuleType]:
    """The modules every installed distribution registered under `group`.

    Sorted by entry-point name so discovery order does not depend on the
    order pip happened to install things. An entry point whose module fails
    to import is logged (name and exception type, nothing else) and skipped:
    one broken plugin must not take the others down.
    """
    modules: list[ModuleType] = []
    for ep in sorted(entry_points(group=group), key=lambda e: e.name):
        try:
            obj = ep.load()
        except Exception as e:
            logger.warning("plugin entry point failed to load: group=%s name=%s error_type=%s", group, ep.name, type(e).__name__)
            continue
        if not isinstance(obj, ModuleType):
            logger.warning("plugin entry point is not a module: group=%s name=%s value_kind=%s", group, ep.name, type(obj).__name__)
            continue
        modules.append(obj)
    return modules


def resolve_plugin_dir(configured: str) -> tuple[str | None, str | None]:
    """Map a configured directory onto ``(directory_on_disk, dotted_prefix)``.

    ``dotted_prefix`` is None when the directory is real but not importable as a
    package: the caller should then load each file by location. Both None means
    nothing usable was found and the caller should warn and skip.
    """
    raw = (configured or "").strip()
    if not raw:
        return None, None

    # Existing filesystem paths identify the requested directory. Resolve the
    # package from its real ancestry: CWD may be outside the importable root,
    # and a same-named installed package must not replace a directory that
    # imports as itself.
    relative = raw.removeprefix(os.getcwd()).removeprefix(os.sep).strip()
    dotted = relative.replace(os.sep, ".")
    # Windows also takes "/", the documented spelling: "pkg/tools" named no
    # package there (Windows verification, 2026-12-11).
    if os.altsep:
        dotted = dotted.replace(os.altsep, ".")
    shadowed = None
    for candidate in (raw, relative):
        if not candidate or not os.path.isdir(candidate):
            continue
        directory = os.path.abspath(candidate)
        real_directory = os.path.realpath(directory)
        parent = real_directory
        parts = []
        while os.path.isfile(os.path.join(parent, "__init__.py")):
            parts.insert(0, os.path.basename(parent))
            parent = os.path.dirname(parent)
        ancestry = ".".join(parts)
        packages = [ancestry] if parts else []
        # A namespace parent stops the ancestry scan before the full import
        # name. Its configured spelling can still reach an installed copy.
        if parts and dotted:
            packages.append(dotted)
        # A regular package can also sit below a namespace parent, which has
        # no __init__.py. Use existing import roots without extending sys.path.
        for root in sys.path:
            if not isinstance(root, str):
                continue
            absolute_root = os.path.abspath(root or os.getcwd())
            real_root = os.path.realpath(absolute_root)
            # Resolving a package symlink erases its import name. Keep the
            # logical path too, even when the import root is itself a symlink.
            for target, base in dict.fromkeys((
                (directory, absolute_root), (directory, real_root), (real_directory, real_root),
            )):
                try:
                    suffix = os.path.relpath(target, base)
                except ValueError:
                    continue
                if suffix not in (".", os.pardir) and not suffix.startswith(os.pardir + os.sep):
                    packages.append(suffix.replace(os.sep, "."))
        for package in dict.fromkeys(packages):
            try:
                spec = importlib.util.find_spec(package)
            except Exception:
                spec = None
            if not (spec and spec.origin):
                continue
            location = os.path.dirname(spec.origin)
            if os.path.realpath(location) == real_directory:
                return directory, package
            if parts and package in (ancestry, dotted) and spec.submodule_search_locations:
                shadowed = directory, package, location
        if shadowed is None:
            return directory, None
        # The directory's own package is imported from elsewhere: a checkout
        # beside a non-editable install, with CWD off sys.path. This copy
        # cannot get package context, so the spelling resolves as before.
        break

    # A dotted package or the documented slash spelling can name an installed
    # package even when its directory is not relative to this working directory.
    if dotted:
        try:
            spec = importlib.util.find_spec(dotted)
        except Exception:
            spec = None
        if spec and spec.origin:
            # An importable package. Trust ITS location, not the string: this is
            # also how a caller may pass a dotted name instead of a path.
            found = os.path.dirname(spec.origin)
            if shadowed:
                logger.warning(  # phi: ok deployment plugin paths and import names, not health data
                    "a plugin directory's package is imported from elsewhere; loading that copy: "
                    "directory=%s package=%s imported_from=%s", shadowed[0], dotted, found,
                )
            return found, dotted

    if shadowed:
        # A path spelling names no package, and an explicit path is never
        # swapped for another copy, so its files load by location.
        logger.warning(  # phi: ok deployment plugin paths and import names, not health data
            "a plugin directory's package is imported from elsewhere; loading its files by location, "
            "so modules with relative imports fail: directory=%s package=%s imported_from=%s", *shadowed,
        )
        return shadowed[0], None

    return None, None


def import_plugin_module(directory: str, dotted_prefix: str | None, filename: str) -> tuple[str, ModuleType]:
    """Import one plugin file, by package path when there is one.

    Returns ``(module_name, module)``. The name is what the caller keys tools or
    agents by, so it stays readable for a file-loaded module too: the directory
    name plus the stem, rather than a synthetic token.
    """
    stem = filename[:-3] if filename.endswith(".py") else filename

    if dotted_prefix:
        module_name = f"{dotted_prefix}.{stem}"
        return module_name, importlib.import_module(module_name)

    path = os.path.join(directory, filename)
    module_name = f"{os.path.basename(directory.rstrip(os.sep))}.{stem}"
    spec = importlib.util.spec_from_file_location(module_name, path)
    if not spec or not spec.loader:
        raise ImportError(f"Cannot load plugin module from {path}")
    module = importlib.util.module_from_spec(spec)
    # Registered before exec so a module that imports itself (or is re-entered
    # by a decorator) sees a partially-initialised module rather than looping.
    import sys

    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module_name, module
