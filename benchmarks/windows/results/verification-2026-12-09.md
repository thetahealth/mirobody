# Windows verification — `feat/1.6.5-models` at `2f666f1`

A full pass on a native Windows 11 machine: install, the five gates, the CLI and
MCP surfaces, the Docker Compose files, and the local-model speed matrix from
[`../../windows/`](../../windows/). It records what passed, what failed, and the
cause of each failure, so a Windows result is not read later as a Linux one.

This is a verification record, not a fix. Every finding below was reproduced on
the machine described here and names the command that reproduces it.

## The machine

| | |
| --- | --- |
| OS | Windows 11 Pro, `10.0.26300` |
| CPU | Intel `i5-14400F`, 10 cores / 16 threads |
| Memory | 31.8 GB |
| GPU | NVIDIA GeForce RTX 5060, 8151 MiB, compute capability **12.0 (`sm_120`)**, driver 610.88 |
| Python | 3.13.13 (the interpreter the venv was built from) |
| Console / ANSI code page | 936 (Simplified Chinese); `locale.getpreferredencoding()` = `cp936` |
| Shell | Windows PowerShell 5.1 (`5.1.26100.9818`); no PowerShell 7 installed |
| Git | 2.55.0.windows.5, `core.autocrlf=true` (the Windows installer default) |
| Docker | CLI 29.8.2, Compose v5.6.0; Docker Desktop installed but **not running** |
| Checkout | [`thetahealth/mirobody`](https://github.com/thetahealth/mirobody) `feat/1.6.5-models` at `2f666f1` ("setup: load the answering model before GLM-OCR") |
| llama.cpp | b11429 (`d81235049`) — the same build the 1.5.6-rc results used |
| Weights | `MiniCPM5-2B-Q8_0.gguf` (2,679,710,688 B), `MiniCPM5-2.6B-DSpark.gguf` (652,730,240 B) |

The two properties that matter for everything below: the console/locale is
**cp936, not UTF-8**, and `core.autocrlf` is **true**. Neither is exotic on
Windows — both are what the installers do on a Chinese-locale machine — and
each one breaks a different part of a checkout.

## Summary

| Area | Result |
| --- | --- |
| `pip install -e '.[app,test]'` | passes, 150 distributions |
| `ruff check mirobody examples` | passes, 0 findings |
| `python -m compileall -q mirobody` | passes |
| `lint-imports` | passes, 6 contracts kept, 0 broken |
| `import mirobody.kernel.meds, mirobody.kernel.query` | passes |
| `pytest -q` (as checked out, cp936) | **36 failed, 77 errors**, 3827 passed, 223 skipped, 16 xfailed |
| `pytest -q` (`PYTHONUTF8=1`) | **25 failed, 2 errors**, 3913 passed, 223 skipped, 16 xfailed |
| `pytest -q` on a minimal `.[test]` install (CI's `test-build`) | **fails at collection**, F9 |
| `mirobody resolve` / `device-bundle` / `init` / `doctor` / `help` | pass |
| `mirobody import apple` (synthetic export, `.xml` and `.zip`) | pass, 9 readings / 8 indicators |
| MCP stdio handshake, 9 tools, the three offline tools | pass (one resource fails, F2) |
| `docker compose config` (repo, with and without `--profile local`) | pass |
| `docker compose config` (`mirobody init` output) | pass |
| `benchmarks/windows/test-native.ps1` | **23/23 checks pass** under PowerShell 5.1 |
| Speed matrix, GPU (6 configurations) | **6/6 completed** — see the table below |
| Speed matrix, CPU (3 configurations) | **3/3 completed** — see the table below |

Two findings belong to `feat/1.6.5-models` itself: the branch adds
`mirobody/utils/config/hardware.py` and its test module, and the AMD sysfs case
in it (F7) was written against a POSIX filesystem; and the branch adds two test
modules that abort the minimal-install collection (F9). The other seven
reproduce on a Windows checkout of `main`, because the files they live in are
identical to `main`'s:

| File | On this branch |
| --- | --- |
| `mirobody/utils/config/hardware.py`, `mirobody/tests/test_local_hardware.py` (F7) | **added by the branch** (`A`) |
| `mirobody/tests/test_answer_gate.py`, `mirobody/tests/test_written_call.py`, `conftest.py` (F9) | **added by the branch** (`A`); `conftest.py` unchanged |
| `tests/agent/test_local_eval_contract.py` (F1) | unchanged |
| `mirobody/units/essence.py`, `.gitattributes` (F2) | unchanged |
| `benchmarks/windows/speed_windows.ps1` (F3) | unchanged |
| `mirobody/utils/config/agent_options.py` (F4) | unchanged |
| `mirobody/stack.py` (F5) | unchanged |
| `mirobody/tests/test_plugin_dir_regressions.py` and the other symlink modules (F6) | unchanged |

The branch is 13 commits and 97 files ahead of `main` (`2f666f1`), so the pass
above tested those 13 commits as well as the Windows base they sit on.

`pytest` collects 4,179 items here (4,102 that ran plus 77 that errored at
setup). `docs/testing.md` records 3,979 for 1.6.4; the difference is the seven
test modules this branch adds — `test_answer_gate.py`,
`test_extraction_part_lost.py`, `test_local_hardware.py`,
`test_medication_history.py`, `test_medication_rids.py`,
`test_setup_preload_order.py` and `test_written_call.py`.

## Findings

### F1 — a UTF-8 checkout is read with the locale encoding (`cp936`)

**Severity: high for anyone on a non-UTF-8 Windows.** 75 of the 77 errors and 11
of the 36 failures in the as-checked-out run come from one class of bug: text is
read without naming an encoding, so Python uses the locale codec.

The fixture that fails first:

```text
tests\agent\test_local_eval_contract.py:28: in manifest
    cases = [json.loads(line) for line in (BENCH / "cases.jsonl").read_text().splitlines()]
E   UnicodeDecodeError: 'gbk' codec can't decode byte 0xa2 in position 159
```

`Path.read_text()` with no argument uses `locale.getpreferredencoding(False)`,
which is `cp936` here. The file is UTF-8. Every UTF-8 file read this way is
affected; a file that happens to be pure ASCII is not, which is why the failure
depends on the data and not only on the code.

Reproduce:

```powershell
.venv\Scripts\python.exe -m pytest -q mirobody\tests\test_local_eval_contract.py
# 75 errors;  with PYTHONUTF8=1: 0
```

The suite has **94 call sites** that create or read text without an explicit
encoding: `mirobody/tests/` (the shipped tests), `tests/` (the published
modules), and `benchmarks/`/`demo/` tooling. `PYTHONUTF8=1` removes the whole
class in one step, which is why the second run is the one that shows the real
defects.

Suggested fix: add `encoding="utf-8"` at those call sites (the production code
mostly already does), or pin `PYTHONUTF8=1` in the CI job that runs on Windows.
Both are worth doing: the first fixes the local developer's run, the second
guards the next file somebody adds.

### F2 — `ucum-essence.xml` fails its pinned SHA-256 after an `autocrlf` checkout

**Severity: high — a Windows clone silently ships a UCUM table the code refuses.**

`mirobody/units/essence.py` pins the published UCUM 2.2 file by digest and
refuses anything else, deliberately: an edited copy would make a check against
it meaningless. With `core.autocrlf=true` git converts the file's 2,058 line
endings to CRLF on checkout, and the digest no longer matches:

```text
$ python -c "import mirobody.units.essence as e; print(e.version())"
ValueError: res/ucum/ucum-essence.xml is not the published UCUM 2.2 file

$ git ls-files --eol mirobody/res/ucum/ucum-essence.xml
i/lf    w/crlf  attr/                 mirobody/res/ucum/ucum-essence.xml

$ python - <<'PY'
import hashlib, pathlib
raw = pathlib.Path("mirobody/res/ucum/ucum-essence.xml").read_bytes()
print(hashlib.sha256(raw).hexdigest())                  # as checked out
print(hashlib.sha256(raw.replace(b"\r\n", b"\n")).hexdigest())
PY
4b2e4703...   as checked out
dfccea1b...   the digest the module pins, and what the file hashes to with LF
```

Three gate tests fail on it, and one MCP resource does:

| Surface | Effect |
| --- | --- |
| `test_arbitrary_units.py::test_the_arbitrary_units_are_the_ones_ucum_marks_arbitrary` | fails |
| `test_units_follow_ucum.py::test_every_family_unit_reads_as_ucum_reads_it` | fails |
| `test_engine_coverage.py::test_every_conversion_factor_is_the_one_ucum_defines` | fails |
| MCP resource `mirobody://bundle` | raises `ValueError` |

`convert_unit`, `normalize_unit` and `resolve_indicator` are **not** affected —
they convert through the family/scale tables, not through `essence.magnitude`,
so the tool surface a model calls still answers. The damage is the three gates
and the bundle resource.

Suggested fix: pin the file in `.gitattributes`, the way `*.sh` already is:

```gitattributes
mirobody/res/**/*.xml text eol=lf
mirobody/res/**/*.tsv text eol=lf
```

The `.gitattributes` header already documents this exact failure mode for the
LFS bundles ("a pattern that stopped matching would check out the LFS POINTER
TEXT"); a text artifact that is hashed has the same requirement for the same
reason — the bytes are the contract.

### F3 — the Windows benchmark cannot read `nvidia-smi` when it is piped

**Severity: medium — the two guards written for RTX 50-series cards do nothing.**

`benchmarks/windows/speed_windows.ps1` reads the GPU twice with a pipeline:

```powershell
$cc = & nvidia-smi --query-gpu=compute_cap --format=csv,noheader 2>$null | Select-Object -First 1
if ($LASTEXITCODE -eq 0 -and $cc -match '^\s*(\d+)\.') { $Sm = [int]$Matches[1] }
```

Under Windows PowerShell 5.1 `$LASTEXITCODE` is **`-1`**, not `0`, because
`Select-Object -First 1` closes the pipeline and terminates the native process:

```text
$ cc = & nvidia-smi --query-gpu=compute_cap --format=csv,noheader | Select-Object -First 1
$ cc; $LASTEXITCODE
12.0
-1
```

Two consequences, both visible in this run's log:

- `$Sm` stays `$null`, so `$CudaWanted` is `llama-cuda`, not `llama-cuda-13.4`.
  The search sorts the installed `llama-cuda*` directories with the wanted one
  first, so with both present it selects the CUDA 12.4 build — the one that has
  no `sm_120` kernels and cannot run on an RTX 50-series card. This is precisely
  the failure the 1.5.6 pass added the check for. Measured:

  ```text
  Sm=  CudaWanted=llama-cuda        -> llama-cuda, llama-cuda-13.4
  Sm=12 CudaWanted=llama-cuda-13.4  -> llama-cuda-13.4, llama-cuda
  ```
- `Get-VramMb` returns `$null`, so every row of the summary reads `vram_mb n/a`
  where the recorded 1.5.6 pass has VRAM numbers.

The run's own header shows it: `CUDA build ... (sm_, wanted llama-cuda)`.

Suggested fix: keep the command and the exit code apart from the pipeline.

```powershell
$raw = & nvidia-smi --query-gpu=compute_cap --format=csv,noheader 2>$null
$rc  = $LASTEXITCODE
$cc  = @($raw)[0]
if ($rc -eq 0 -and $cc -match '^\s*(\d+)\.') { $Sm = [int]$Matches[1] }
```

`test-native.ps1` does not cover this: it checks the parser, `Require-File`,
`Find-Server` and `Run-One`, but never asserts that the capability probe or
`Get-VramMb` returns a number.

### F4 — a prompt template with non-ASCII text is replaced by its path

**Severity: medium — silent, and the failure looks like a working deployment.**

`utils/config/agent_options.py:119` reads a configured prompt file with a bare
`open`, inside a `try` that catches everything:

```python
with open(file_path) as f:          # cp936 on a Chinese Windows
    value = f.read()
except Exception as e:
    logger.warning("prompt template not read from a file: ...")
    value = file_path                # the PATH becomes the prompt text
```

Reproduced with a UTF-8 template containing one Chinese sentence:

```text
$ python -c "from mirobody.utils.config.agent_options import load_prompt_templates; ..."
cjk_template: loaded_text = "C:\Users\...\zh.jinja"   is_path_instead_of_text: True
ascii_template_ok: True
# with PYTHONUTF8=1: loaded_text == "你是 Mirobody 的健康助手。回答要简短。", ok: True
```

The consequence is not an exception a deployment notices; it is a model whose
system prompt is a Windows path. Chinese-language deployments are exactly the
ones that will hit it, and only on Windows.

Suggested fix: `open(file_path, encoding="utf-8")`, and make the fallback keep
the failure visible — a `WARNING` that the file was replaced by its path is
already louder than most, but the read itself should not fail.

### F5 — `mirobody init` into a folder it cannot write raises `AttributeError`

**Severity: low — an error path, on Windows only.**

`stack.py` catches the `OSError` from an unwritable target and calls
`_unwritable()`, which formats its message with `os.getuid()` — an attribute
`os` does not have on Windows:

```text
$ mirobody init .\read-only-folder        # with a deny-write ACE
  File "mirobody\stack.py", line 213, in init_stack
    raise _unwritable(Path(exc.filename or target))
  File "mirobody\stack.py", line 137, in _unwritable
    f"mirobody init, running as uid {os.getuid()}, may not write or read {path}. "
AttributeError: module 'os' has no attribute 'getuid'. Did you mean: 'getpid'?
```

The message it was trying to print is Linux-shaped anyway (`docker run --user
"$(id -u):$(id -g)"`), so on Windows the right text names the folder's
permissions rather than a uid.

Suggested fix: `getuid = getattr(os, "getuid", None)` and a Windows branch in
the message.

### F6 — symlink tests fail on a default Windows install

**Severity: low for the product, medium as a coverage gap.**

**21 tests** fail with `OSError: [WinError 1314] A required privilege is not held
by the client` (`客户端没有所需的特权`): `os.symlink` needs Developer Mode or an
elevated token, and a default Windows 11 install has neither.

| Module | Tests |
| --- | --- |
| `mirobody/tests/test_plugin_dir_regressions.py` | 11 |
| `mirobody/tests/test_plugin_directory_regressions.py` | 9 |
| `tests/server/test_codeql_security.py` | 1 |

The last one is worth naming separately: it is the symlink-escape check on local
storage, i.e. a security property that no Windows CI run currently exercises.

Suggested fix: `pytest.mark.skipif` on a probe (`os.symlink` into `tmp_path`
inside a `try`), the way `test_windows_scripts_regressions.py` already skips
when the shell it needs is absent — plus, for the security case, a CI lane that
enables Developer Mode so the test really runs.

### F7 — two tests assume a POSIX filesystem

**Severity: low.**

- `tests/test_code_tool_capability.py:225` — `tempfile.TemporaryDirectory(dir="/tmp")`
  raises `FileNotFoundError: [WinError 3] ... '/tmp\\tmpb20__uvv'`. Two errors at
  setup; `tmp_path` is the portable form.
- `mirobody/tests/test_local_hardware.py::test_linux_amd_from_sysfs_without_rocm` —
  `hardware.amd_sysfs` builds sysfs paths with `os.path.join`, which on Windows
  yields `\sys\class\drm\card1\device\vendor`, so a fake reader keyed on POSIX
  paths answers nothing and the GPU list comes back empty. `os.path.realpath`
  and `os.path.basename` are applied to the same POSIX-looking strings, which
  Windows also rewrites. `hardware.py` and this test module are **added by this
  branch**, so this is the one failure here that the branch itself owns. The
  code path is Linux-only in production, so the damage is the red gate rather
  than a runtime defect; `posixpath.join` (as `genotype_row_guard.py` already
  does for virtual paths) or a Linux-only marker fixes it.

### F8 — `windows-latest` does not run the shell orchestration

**Severity: informational.**

`test_windows_scripts_regressions.py` skips on `nt` by design
(`skipif(os.name == "nt" or not shutil.which("bash"))`), so the WSL-side
orchestration is only tested where bash exists. That is a deliberate choice;
this note exists because the pass above relied on `test-native.ps1` for the
PowerShell half, and F3 is exactly the kind of defect the half without coverage
produced.

### F9 — the branch turns `.[test]`'s suite red at collection

**Severity: high — the minimal-install gate has been failing for four commits.**

This one is not a Windows finding; it surfaced because this pass ended up
looking at the CI runs the PR sits on. `pip install -e '.[test]'` and then
`pytest -q` — the command `CONTRIBUTING.md` documents and the `test-build` job
runs — aborts before running anything:

```text
ERROR collecting mirobody/tests/test_answer_gate.py
E   ModuleNotFoundError: No module named 'openai'
ERROR collecting mirobody/tests/test_written_call.py
E   ModuleNotFoundError: No module named 'langchain_core'
!!!! Interrupted: 2 errors during collection !!!!
```

Both modules are added by this branch (`b593186`, `2a8116e`), and both live in
`mirobody/tests/`. `conftest.py` states the rule they broke in its own words:
"TWO ROOTS, and both must be listed … A glob that matches nothing fails silently,
so when a test moves, grep this list." `_AGENT_ONLY` and `_PARSE_ONLY` cover the
`tests/` root with globs; the `mirobody/tests/` entries are listed one at a time
(`test_local_hardware.py` is the precedent).

`Test Build` on `feat/1.6.5-models` has failed on every run since `958a7ef`
(`958a7ef`, `546dfc7`, `2b5723d`, `2f666f1`); the last green run is `fccc3e2`.

Fix, two lines in `conftest.py`:

```python
_AGENT_ONLY = [..., "mirobody/tests/test_written_call.py"]
_PARSE_ONLY = [..., "mirobody/tests/test_answer_gate.py"]
```

## What passed

### The CLI, on a cp936 console

| Command | Result |
| --- | --- |
| `mirobody resolve Glucose LDL-C Hemoglobin HbA1c` | 4/4 coded; columns aligned (east-asian width padding works) |
| `mirobody resolve 血红蛋白 低密度脂蛋白胆固醇 血糖 糖化血红蛋白` | 718-7, 13457-7, 2339-0, 4548-4 |
| `mirobody resolve ヘモグロビン 血糖` | 718-7, 2339-0 |
| `mirobody resolve Глюкоза` | 2339-0 |
| `mirobody resolve --symptom 发烧 头痛` | ICPC-3 AS03, NS01 |
| `mirobody resolve --condition 高血压` | `needs-input: icpc3:no-match` (abstains rather than guesses) |
| `mirobody resolve 血脂 血常规 "blood pressure"` | panel abstention, 57021-8, 85354-9 |
| `mirobody device-bundle --out` | 640,407-byte file, digest `sha256:af4a87af…` |
| `mirobody init <folder>` | compose.yaml, compose-python.yaml, 5 `docker/` files, `.env` with 6 new keys |
| `mirobody doctor` | prints the provider table, exit 1 with no key (documented behaviour) |
| `mirobody parse <file>` with no key | one line naming the missing key, no traceback |
| `mirobody parse <absent file>` | `no such file`, exit 1 |

Output encoding was checked from the bytes, not the console: with no
`PYTHONIOENCODING`, `mirobody` writes cp936 and the Chinese rows decode
correctly as cp936 (they decode as garbage as UTF-8, which is the shell's
problem, not the command's). With `PYTHONIOENCODING=utf-8` the same bytes are
valid UTF-8.

### MCP

`mirobody mcp` answered `initialize` + `tools/list` over stdio; the surface
reports 9 tools. Called in-process, `resolve_indicator`, `normalize_unit` and
`convert_unit` all answer correctly (`100 mg/dL` → `5.5506 mmol/L` for
`2339-0`, `1 g/L` → `100 mg/dL`). `mirobody://catalog` is served;
`mirobody://bundle` fails on F2.

### Apple Health import

A synthetic export (9 records, 8 record types, kg and lb, an in-file offset of
`+0800`) was imported from both `export.xml` and `export.zip`:

```text
  bodyMasss              2 readings   70.3975 … 70.4
  steps                  1 readings   4210 … 4210
  oxygenSaturations      1 readings   97 … 97
9 readings · 8 indicators · 2026-11-01 … 2026-11-02
```

The `lb` record converts to kg, the days land in the file's own offset, and the
records that do not decode are counted and named rather than dropped.

### Compose

`docker compose --profile local config -q` exits 0 and resolves the bind mounts
to Windows paths (`D:\...\docker\local-models.ini` →
`/presets/local-models.ini`), with `llama` on `ghcr.io/ggml-org/llama.cpp:server-cuda-v1.1.1`.
The stack written by `mirobody init` also validates (`mirobody_init`, `pg`,
`mirobody`, `mirobody_worker`).

The containers themselves were **not** started: Docker Desktop was not running
on this machine and pulling the images through the system HTTP proxy was out of
scope for this pass. `deploy.sh` is bash, so the deployment path on Windows is
WSL or Git Bash and was not exercised here.

### The benchmark harness self-test

`benchmarks/windows/test-native.ps1` prints **`23 native helper checks passed.`**
under Windows PowerShell 5.1, covering the parser check, `Require-File`,
`Find-Server`, `Find-Uv`, `Assert-FreePort`, `Wait-Server` against a real child,
`Stop-Server` cleanup, and `Run-One`'s failure propagation.

## Speed matrix

Same cases, same weights, same llama.cpp build as the recorded 1.5.6-rc pass, on
the same machine class. GPU and CPU runs are separate invocations; nothing else
was running on the machine during either.

```powershell
powershell -ExecutionPolicy Bypass -File benchmarks\windows\speed_windows.ps1 -Kit C:\mirobody-bench -Only gpu
powershell -ExecutionPolicy Bypass -File benchmarks\windows\speed_windows.ps1 -Kit C:\mirobody-bench -Only cpu
```

### GPU, RTX 5060 (6/6 configurations completed)

| Configuration | Generation tok/s | Prompt tok/s | TTFT s (median) | Acceptance | VRAM |
| --- | --- | --- | --- | --- | --- |
| `vulkan-base` | 106.9 | 4,808 | 1.91 | — | n/a (F3) |
| `vulkan-64k-q8` | 94.5 | 4,416 | 2.08 | — | n/a (F3) |
| `vulkan-dspark7` | 64.8 | 3,455 | 2.64 | 29.5% | n/a (F3) |
| `cuda-base` | 113.9 | 7,142 | 1.30 | — | n/a (F3) |
| `cuda-64k-q8` | 95.6 | 6,835 | 1.34 | — | n/a (F3) |
| `cuda-dspark7` | **142.6** | 4,751 | 1.93 | 29.4% | n/a (F3) |

Against the numbers recorded for 1.5.6-rc on the same hardware:

| Configuration | gen 1.5.6-rc | gen now | pp 1.5.6-rc | pp now |
| --- | --- | --- | --- | --- |
| `vulkan-base` | 113.0 | 106.9 | 5,337 | 4,808 |
| `vulkan-64k-q8` | 116.9 | 94.5 | 5,196 | 4,416 |
| `vulkan-dspark7` | 78.1 | 64.8 | 4,673 | 3,455 |
| `cuda-base` | 120.6 | 113.9 | 7,181 | 7,142 |
| `cuda-64k-q8` | 100.3 | 95.6 | 6,881 | 6,835 |
| `cuda-dspark7` | 164.1 | 142.6 | 5,639 | 4,751 |

CUDA is within 6% on `cuda-base` and `cuda-64k-q8`; Vulkan is 6–18% below the
record. The shapes are unchanged and the ordering is unchanged: CUDA beats
Vulkan, the 8-bit KV cache costs generation rate, DSpark is a large gain on
CUDA and a loss on Vulkan. A different driver (610.88 here, 591.86 in the
record) is the most likely source of the gap; this pass does not separate
driver from thermal state, and does not claim to.

### CPU, 4 threads (3/3 configurations completed)

| Configuration | Generation tok/s | Prompt tok/s | TTFT s (median) | Acceptance | Wall, 2 turns |
| --- | --- | --- | --- | --- | --- |
| `cpu4-base` | 6.9 | 52.2 | 166.6 (169.6) | — | 475 s |
| `cpu4-64k-q8` | 7.3 | 23.0 | 372.0 (384.2) | — | 856 s |
| `cpu4-dspark7` | 5.8 | 52.0 | 167.2 (170.2) | 36.0% | 428 s |

Against the record:

| Configuration | gen 1.5.6-rc | gen now | pp 1.5.6-rc | pp now | wall 1.5.6-rc | wall now |
| --- | --- | --- | --- | --- | --- | --- |
| `cpu4-base` | 6.8 | 6.9 | 53.5 | 52.2 | 472 s | 475 s |
| `cpu4-64k-q8` | 7.4 | 7.3 | 24.5 | 23.0 | 811 s | 856 s |
| `cpu4-dspark7` | 6.5 | 5.8 | 61.7 | 52.0 | 365 s | 428 s |

The CPU behaviour the 1.5.6 pass warned about reproduces, at the same size:
prompt processing falls from 52.2 to 23.0 tok/s (44% of the 32k/16-bit figure)
and time to first token from 167 s to 372 s when the 64k/8-bit-KV preset is used,
and DSpark removes it (52.0 tok/s, 167 s) at unchanged output rate. The GPU shows
no such drop. These are one machine's numbers, not a hardware-independent claim;
`benchmarks/windows/README.md` already says not to turn a single machine's
thread count or DSpark setting into a default, and this pass does not either.

## Reproducing

```powershell
git clone --branch feat/1.6.5-models https://github.com/thetahealth/mirobody.git
cd mirobody
git lfs install; git lfs pull
python -m venv .venv
.venv\Scripts\python.exe -m pip install -e ".[app,test]"

# the five gates
.venv\Scripts\ruff.exe check mirobody examples
.venv\Scripts\python.exe -m compileall -q mirobody
.venv\Scripts\lint-imports.exe
.venv\Scripts\python.exe -c "import mirobody.kernel.meds, mirobody.kernel.query"
.venv\Scripts\python.exe -m pytest -q          # and again with PYTHONUTF8=1

# the Windows harness and the speed matrix
powershell -ExecutionPolicy Bypass -File benchmarks\windows\test-native.ps1
powershell -ExecutionPolicy Bypass -File benchmarks\windows\speed_windows.ps1 -Kit C:\mirobody-bench -Only gpu
```

Two notes for the next pass on this machine class:

- `git clone` of this repository can fail in the LFS smudge step on a slow
  link (`Error downloading object ... smudge filter lfs failed`), and the
  checkout is then left with an **empty index** — `git status` reports every
  file as staged-deleted and `git ls-files` prints nothing. `git reset --mixed
  HEAD` restores it without touching the working tree, and `git lfs pull`
  afterwards fetches the four bundles.
- Run the matrix with `PYTHONUTF8` unset. The harness is PowerShell, but
  `speed_probe.py` is Python, and a run under UTF-8 mode would hide F1 rather
  than confirm it.
