# Windows verification — `feat/1.6.5-models` at `81e71ee5`

A second full pass on native Windows 11, following the first one (`verification-2026-12-09.md`,
`2f666f1`). Part A re-checks the fixes made after 12-09 on a fresh checkout; part B runs the
whole stack on Docker Desktop + WSL 2 and walks the product through the browser on an 8 GB
RTX 5060.

This is a verification record, not a fix. Every line below was produced on the machine
described here; command output is quoted as it appeared.

## The machine

| | |
| --- | --- |
| OS | Windows 11 Pro, `10.0.26300` |
| GPU | NVIDIA GeForce RTX 5060, 8151 MiB, compute capability **12.0 (`sm_120`)**, driver 610.88 |
| Python | 3.13.13 (Miniconda; venvs built from it) |
| Console code page | 936; `locale.getpreferredencoding()` = `cp936` |
| Shell | Windows PowerShell 5.1 (`5.1.26100.9818`) |
| Git | 2.55.0.windows.5, `core.autocrlf=true` |
| Docker | Docker Desktop engine 29.8.2, Compose v5.6.0, WSL 2 (Ubuntu 24.04, user `root`) |
| WSL memory | 20,973,481,984 B (`docker info`); `free -g` reports 19 GB |
| Checkout | `thetahealth/mirobody` `feat/1.6.5-models` at `81e71ee5` |
| llama.cpp | server-cuda-v1.1.1 (build 12977, commit 1579b0254) |

`core.autocrlf=true` and cp936 are the settings this machine actually has; neither was changed.

## A. Native Windows

| Step | Result |
| --- | --- |
| A1 environment | `cp936`, `core.autocrlf=true`, user-level `PYTHONUTF8` empty; RTX 5060 1033/8151 MiB |
| A2 fresh clone | `81e71ee5`; `git status --short` empty; all four checked files `w/lf` |
| A3 `pip install -e '.[app,test]'` | exit 0 (22.7 min); `ruff` All checks passed; `compileall` 0; `lint-imports` 6 kept / 0 broken; `import ok` |
| A4 `pytest -q`, cp936 | **2 failed, 4006 passed, 240 skipped, 16 xfailed, 1 error** (135.9 s) |
| A4 `pytest -q`, `PYTHONUTF8=1` | **2 failed, 4006 passed, 240 skipped, 16 xfailed, 1 error** (125.0 s) |
| A5 minimal `.[test]` | **fails at collection**: `ZoneInfoNotFoundError` in `test_sleep_scores.py` (`tzdata` not declared) |
| A6 UCUM / bundle | `ucum 2.2`, `bundle ucum 2.2` |
| A7 `init` into an unwritable dir | exit 1, no traceback; message names the temporary file, see F2 |
| A8 `test-native.ps1` | 25 checks passed; `Get-NvidiaSmiLine` → `12.0` |
| A9 speed matrix (optional) | 6/6 GPU configurations; `(sm_12, wanted llama-cuda-13.4)`; `vram_mb` populated |

The two A4 failures and the one error are identical under both encodings:

```
FAILED mirobody/tests/test_plugin_dir_regressions.py::test_a_checkout_beside_an_installed_copy_loads_the_installed_package[False-relative]
FAILED mirobody/tests/test_plugin_dir_regressions.py::test_a_checkout_beside_an_installed_copy_loads_the_installed_package[True-relative]
ERROR tests/test_code_tool_capability.py::test_a_local_model_computes_in_python_when_a_docker_socket_answers
```

```
>       assert prefix == f"{package}.tools"
E       AssertionError: assert None == 'plugin_pkg_a3cc46a4.tools'
mirobody\tests\test_plugin_dir_regressions.py:130
```

```
>       server = socketserver.UnixStreamServer(str(path), _FakeDaemon)
E       AttributeError: module 'socketserver' has no attribute 'UnixStreamServer'
tests\test_code_tool_capability.py:243
```

A5, after adding `tzdata` to `.venv-min` (supplementary, not part of the run):

```
2 failed, 2848 passed, 396 skipped, 16 xfailed in 26.52s
```

— the same two `plugin_dir` failures.

## B. The whole stack (Docker Desktop + WSL 2)

Everything below ran in WSL (`~/mirobody-win-165`), served at `http://127.0.0.1:18060`.

| Step | Result |
| --- | --- |
| B2 clone in WSL | `81e71ee5`, 632 s, `git status --short` empty after LFS |
| B3 build + deploy | `deploy_exit=0`, 305 s; `Open http://localhost:18060`; llama / mirobody / worker / pg all healthy |
| B4 setup recommendation | `machine: NVIDIA GeForce RTX 5060 (8 GB), 20 GB of memory in WSL`; `fits: {'small': 'gpu', 'medium': 'partial', 'large': 'no'}`; `recommended: small` |
| B5 small profile | both models loaded; answering model before the reader; **no tensor override**, no `no kernel image`; VRAM 1228 → 7449 MiB of 8151 |
| B6 `doctor --probe` ×2 | no `FAIL`; `vision OK (via ocr: local-ocr)`; `served`/`chat`/`text`/`ocr` PASS |
| B7 browser flow | PDF and photo both processed; WBC `5.87 10^9/L`, RBC `4.91 10^12/L` in the indicator list; both questions answered (6.0 s and 8.1 s to the value); no `ERROR`/`CRITICAL` in 30 min of logs |
| B8 medium switch (optional) | old models unloaded first, then medium loaded, then `glm-ocr` returned; doctor twice, 0 `FAIL`; switched back to small and both small models `loaded` |

B5's two lines:

```
mirobody-1 | ... "msg":"waited for the answering model before the reader: model=minicpm5-2b status=loaded duration_ms=6008" ...
llama-1    | ... load_model: loading model 'openbmb/MiniCPM5-2B-GGUF:Q8_0'
llama-1    | ... load_model: loading model 'ggml-org/GLM-OCR-GGUF:Q8_0'
```

B8's sequence (`win-switch-medium` recorder, one sample every 3 s):

```
12:32:23 {'glm-ocr': 'loaded', 'minicpm5-2b': 'loaded'}
12:32:33 {'minicpm5-15b-a2.5b': 'loading'}
12:32:49 {'minicpm5-15b-a2.5b': 'loaded'}
12:32:52 {'glm-ocr': 'loaded', 'minicpm5-15b-a2.5b': 'loaded'}
```

and the llama log:

```
unload: stopping model instance name=glm-ocr
unload: stopping model instance name=minicpm5-2b
load_model: loading model 'openbmb/MiniCPM5-15B-A2.5B-GGUF:Q4_K_M'
load_model: loading model 'ggml-org/GLM-OCR-GGUF:Q8_0'
```

Medium on this card: VRAM 6805 MiB with `glm-ocr` beside it, `doctor` `FAIL` count 0.

## Findings

**F1 — `tests/test_code_tool_capability.py` cannot run on Windows.** The `daemon` fixture
builds `socketserver.UnixStreamServer`, which Windows's `socketserver` does not export; the
test errors at setup under both encodings. It is one error, not a failure.

**F2 — `mirobody init` names a temporary file, not the folder.** With write access denied on
`D:\mirobody-win-ro`, the message is

```
mirobody init may not write or read D:\mirobody-win-ro\.compose.yaml.ojptvn2c. Choose a folder you can write to, or give yourself write access to this one.
```

There is no traceback and the exit code is 1, but the path in the sentence is an internal
`mkstemp`-style name; the folder that cannot be written is not named.

**F3 — the minimal `.[test]` install still stops at collection on Windows.** `tzdata` is not a
declared dependency, and Windows has no system tz database, so
`mirobody/tests/test_sleep_scores.py` raises `zoneinfo._common.ZoneInfoNotFoundError` while
collecting. Adding `tzdata` by hand lets the run finish (2,848 passed; the same two
`plugin_dir` failures as A4). This is a different cause from 12-09's F9 but the same phase.

**F4 — `test_a_checkout_beside_an_installed_copy_loads_the_installed_package` fails under both
encodings.** `resolve_plugin_dir` returns `prefix=None` with the warning
`a plugin directory's package is imported from elsewhere; loading its files by location`, so
`assert prefix == "plugin_pkg_….tools"` fails. Reproduces on `D:` with `%TEMP%` on `C:`.

**F5 — no knowledge index in the image.** `mirobody fetch knowledge` could not reach
MedlinePlus/FDA during the build and was allowed to fail, as the Dockerfile says. The
`knowledge/` tier is off in this stack.

## Environment notes (not findings)

- **Network.** `github.com`'s git smart-HTTP was reset (`git ls-remote` stalls at 0 B;
  `/info/refs` reset after 21.9 s) and its media host served ~1 KB/s, so the checkout was cloned
  through `ghfast.top` and the four LFS objects through
  `gh-proxy.com` + `media.githubusercontent.com`. PyPI was ~9 KB/s direct, so installs used
  `mirrors.aliyun.com`. `huggingface.co` is unreachable and `hf-mirror.com` served ~110 KB/s, so
  the three GGUFs were fetched from ModelScope (~12 MB/s) and placed in the `mirobody_models`
  volume in llama.cpp's HF cache layout (`models--org--repo/blobs/<sha256>` +
  `snapshots/<rev>/<file>` + `refs/main`); the blob SHA-256 matched HF's. `HF_ENDPOINT` is still
  set in `.env`. Docker Hub was unreachable, so `DOCKER_MIRROR=docker.1ms.run/`; ghcr.io stalled
  on the 7 GB llama.cpp image, which was pulled from `ghcr.nju.edu.cn` and re-tagged. A local
  HTTP proxy rewrote apt's archive hosts to Aliyun during the image build. No credentials are
  recorded here.
- **Ports.** 18062 was already held by a pre-existing `mirobody-pg-1` (not this run's), so the
  stack used `PG_HOST_PORT=18072`, as `deploy.sh` itself advises.
- **Desktop GPU use at B1.** A game held 5821 MiB and 90% of the GPU when B1 ran; it was closed
  before B5, whose baseline was 1228 MiB.
- **Host disk.** Late in part B the C: drive (where Docker Desktop's 36 GB VM disk lives) filled
  up. The engine went read-only, containers exited 127, and the setup page briefly returned 500
  from `OSError: [Errno 5]` reading `/etc/mime.types`. Cleaning 1.64 GB of caches, restarting
  Docker and recreating the containers fixed it. The first medium-model load failed because a
  `docker cp` into the volume was written while the filesystem was read-only and the blob's
  SHA-256 did not match; after the copy was redone and verified, the second load succeeded. That
  failure was the volume's, not the product's.

## What this pass answers

- The 12-09 cp936/autocrlf failures are gone: A4 is down from 36 failed / 77 errors to 2 failed
  / 1 error, and the two encodings agree; the four gates pass; UCUM and the bundle read.
- The minimal install still cannot collect on Windows, for a new reason (`tzdata`).
- `mirobody init` no longer raises, but its message names a temporary file.
- The stack runs end to end on Windows with an 8 GB RTX 5060: small fits whole on the GPU
  (7.4 GB of 8.2 GB with the desktop's 1.2 GB), the answering model loads before GLM-OCR, a
  photo uploaded right after load is answered (WBC and RBC both correct), and the medium size
  unloads the old models before loading.

## Fixed after this pass

All four findings that are the code's are fixed in the 1.6.5 release commit; F5 is the build's
network, not the code.

- **F4 was a defect.** `resolve_plugin_dir` turned only `\` into the package's dots, so on Windows
  the documented spelling `pkg/tools` named no package and its modules lost their relative
  imports. `/` (`os.altsep`) now counts too. CI's Windows job now runs
  `test_plugin_dir_regressions.py`.
- **F3 was a defect.** A Windows library install resolved no named zone, UTC included.
  `tzdata` is now a dependency on Windows only, and the Windows CI job installs the package's own
  dependencies and runs `test_sleep_scores.py`.
- **F2.** `mirobody init` names the folder it may not write to. The same random name showed on
  macOS and Linux.
- **F1.** The `daemon` fixture skips where `socketserver` has no Unix-socket server.
