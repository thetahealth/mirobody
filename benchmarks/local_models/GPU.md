# The local sizes on an NVIDIA GPU

[`gpu_check.py`](gpu_check.py) and [`gpu_stack_check.sh`](gpu_stack_check.sh)
answer what the 100 questions in this directory do not: on a machine with an
NVIDIA GPU, does each size load beside GLM-OCR, how much GPU and system memory
does it take, where does llama.cpp put a mixture of experts' experts when the
GPU is short, and how fast does it read and write. Their figures are what
`gpu_gb`, `ram_gb` and `cpu_gb` in `config.llm.yaml` (`LOCAL_SETUP` tiers)
should say, and those decide which size the setup page suggests
([`mirobody/kernel/infra/config/hardware.py`](../../mirobody/kernel/infra/config/hardware.py)).

## What the machine needs

- Linux, or WSL 2, with an NVIDIA driver for CUDA 12.8 (570 or later): the
  `server-cuda` images are built on CUDA 12.8.1.
- Docker with the NVIDIA Container Toolkit:
  `docker run --rm --gpus all ubuntu nvidia-smi` prints the GPU.
- `python3` (3.9 or later) and `git` with Git LFS. Nothing from the app is
  installed on the host.
- About 90 GB free for Docker: two CUDA images of 2.7 GB, the CPU image, and
  the models (small 4.1, medium 10.6, large 31.0 GB), plus the app image
  `gpu_stack_check.sh` builds.
- ghcr.io and huggingface.co. Where Hugging Face is unreachable, export
  `HF_ENDPOINT=https://<mirror>` first; where PyPI is slow, `PIP_INDEX_URL`.

## Run

Stop anything else using the GPU first, a Mirobody stack's model service
included (`docker compose stop llama`): the figures are what each size takes
alone beside GLM-OCR.

```bash
git fetch origin && git checkout <branch under test> && git pull && git lfs pull
python3 -I mirobody/kernel/infra/config/hardware.py        # should name the GPU and the memory
python3 benchmarks/local_models/gpu_check.py --list # the variants
python3 benchmarks/local_models/gpu_check.py        # pin, ngl99, newest, half-experts, cpu
bash benchmarks/local_models/gpu_stack_check.sh     # after gpu_check.py: deploys this checkout
```

`gpu_check.py` starts one llama.cpp router container per variant on port
18091, loads GLM-OCR and then each size's answering model, and the other way
round; it records the router's status, `nvidia-smi` per process, resident
memory, the child logs that say where weights went (`overflowing` counts the
layers whose experts `--fit` left in system memory, which `offloaded 42/42
layers` does not say), and in each order three timed requests and one photo
through GLM-OCR (and through the large size, which reads photos). For the
large size on a GPU it also asks one question with thinking on at low effort,
as the app does, and one at high effort, which the preset's `reasoning-budget`
should stop near 2,048 tokens. The first run
downloads the models, which can take an hour or more. Add
`--variants no-mtp,moe-cache` to also run the large size without its MTP draft
and with a GPU cache of CPU experts. For the large size alone, with and
without its draft, on the pinned and the newer build and on the CPU:

```bash
python3 benchmarks/local_models/gpu_check.py --variants pin,no-mtp,newest,cpu --sizes large
```

| Variant | What it answers |
| --- | --- |
| `pin` | The branch's GPU preset on the build compose.yaml pins: does each size load and fit beside GLM-OCR with no `ngl`, `--fit` placing experts? |
| `ngl99` | The same with `ngl = 99`, as 1.6.4 shipped, which turns `--fit` off: does the large size fail to load on a 24 GB GPU? |
| `newest` | A newer build with images on ghcr.io (b13043), for its CUDA work on Qwen4: is it faster? |
| `half-experts` | Half the MoE layers' experts on the CPU (`n-cpu-moe`), as a smaller GPU would hold them: how much slower? |
| `cpu` | The `local-cpu` profile with no GPU: memory and speed of each size on this CPU. |

`gpu_stack_check.sh` runs `./deploy.sh` with `COMPOSE_PROFILES=local`,
building the app image from this checkout, then records the `This machine:`
line deploy.sh prints, `LOCAL_HARDWARE` in `.env`, what `GET /api/setup`
suggests, and `mirobody doctor --probe` with each size answering, switching
sizes as the setup page does; it lists each model the router loaded and any
that `--fit` could not place whole (`tensor overrides to CPU`). It uses the
checkout's `.env`: run it on a checkout made for the test.

## Results

Each script writes a directory under `~/mirobody-gpu-check/` and a `.tar.gz`
of it. The prompts and the photo are synthetic; the files describe the
machine (GPU, CPU, memory, driver) and the checkout, nothing about a person.

### RTX 4090, 2026-12-10, third run: the large size whole in either order

The same machine on `f537f62c`, which leaves the large size llama.cpp's
default 1 GiB `fit-target` and unloads the other models when the size
changes: `pin`, large only, timed in both orders, then `gpu_stack_check.sh`.

- **Whole in either order:** loaded after GLM-OCR, llama.cpp estimated
  17,894 MiB for the large size against 20,632 free, and no layer's experts
  went to system memory. Both orders held 22,579 MiB with GLM-OCR (19,514 for
  the large size, 3,050 for GLM-OCR) and 23,475 after the requests, read
  prompts at 3,948 and 4,021 tokens a second and wrote at 185 and 192. All
  seven replies were the same byte for byte in both orders.
- **`gpu_stack_check.sh`:** each size loaded first and GLM-OCR after it, no
  load printed `tensor overrides to CPU`, and the large size held 22,723 MiB
  after its doctor run, against 19.7 GB in the second run. `doctor --probe`
  passed every check. The two text-only sizes no longer print a vision line:
  loaded before the doctor runs, the router says they cannot see, so photos
  route to the OCR entry and its probe covers them.

### RTX 4090, 2026-12-10, second run: the draft with the large size whole

The same machine on `7d4aacf2`: `pin,no-mtp`, large only, timed in both
orders, then `gpu_stack_check.sh`. Answering model loaded first, so it sits
whole on the GPU with or without the draft:

| Large size, loaded before GLM-OCR | Draft (`pin`) | No draft |
| --- | ---: | ---: |
| GPU memory with GLM-OCR, at load / after the requests | 22.0 / 22.9 GB | 21.2 / 22.0 GB |
| Writes: short / thinking replies | 176 / 205 tok/s | 135 / 129 tok/s |
| Reads a prompt | 4,030 tok/s | 4,300 tok/s |
| Thinking at low / high effort | 3.9 / 6.6 s | 5.9 / 10.1 s |
| The photo, read by the large size | 3.9 s | 5.3 s |

- **The draft pays on this GPU too:** 30% faster on short replies, a third
  less time on thinking replies and a quarter on the photo, for prompts read
  6% slower and 0.9 GB. The preset keeps it.
- **Greedy replies:** the draft changed two of three short replies and both
  thinking replies, in wording and bold marks; the figures they open with are
  the same. Each variant also changed two replies between the two load
  orders, which placed the experts differently; with the same placement in
  both orders the third run's replies were the same byte for byte.
- **Thinking:** at high effort the model thought about twice as long as at
  low (1,402 against 718 characters) and wrote 1,257 tokens in all, under the
  2,048 budget, so the stop was again not reached; no request failed.
- **Load order matters more than the draft.** With GLM-OCR loaded first the
  large size kept 8 layers' experts in system memory (6 without the draft) and
  read prompts at 555 tokens a second against 4,030, wrote at 116 against 176.
  `--fit` sizes a model to the GPU memory free when it loads, and the
  preset's `fit-target = 4096`, meant to leave room for GLM-OCR, counted it a
  second time once it was loaded: llama.cpp estimated 17,894 MiB for the model
  against 20,632 free, with a 5,205 MiB target (the 4,096 and 1,109 more, the
  same without the draft). With llama.cpp's default 1 GiB the target would be
  2,133, and the model fits whole with 605 MiB to spare by the same estimate;
  loaded first it fits with either. The large section now leaves the default,
  and the third run loaded it whole in this order.
- **`gpu_stack_check.sh`:** `doctor --probe` passed every check for every
  size on both runs, and vision on the two text-only sizes reads `cannot read
  images: photos go to the OCR entry`. But the large size loaded while GLM-OCR
  was still loaded from the medium size's turn, and its log says `tensor
  overrides to CPU`, which only a load that left experts in system memory
  prints: 19.7 GB on the GPU, against 22.0 loaded first. Choosing a size on
  the setup page did the same: the new size loaded beside GLM-OCR, or, with
  `--models-max 2`, beside the size before. The page now unloads both first,
  and `gpu_stack_check.sh` switches sizes that way.

### RTX 4090, 2026-12-10: the large size as it ships

The machine of 2026-12-09 below, on the checkout that ships UD-IQ3_XXS with
its MTP draft and thinking budget (`303619c6`); `pin,no-mtp,newest,cpu`,
large only, then `gpu_stack_check.sh`. That version of `gpu_check.py` timed
the requests with GLM-OCR loaded first only.

| Variant | Experts in system memory, GLM-OCR first | GPU memory, answering model first, with GLM-OCR | Writes: short / thinking replies | Reads a prompt |
| --- | --- | ---: | ---: | ---: |
| `pin`, the draft on v1.1.1 | 8 of 42 layers' | 22.1 GB, all on the GPU | 99.6 / 108 tok/s | 550 tok/s |
| `no-mtp` | 6 of 41 layers' | 21.2 GB, all on the GPU | 95.1 / 92.5 tok/s | 1,000 tok/s |
| `newest`, the draft on b13043 | 8 of 42 layers' | 22.1 GB, all on the GPU | 98.4 / 108 tok/s | 556 tok/s |

- **Loaded first, the large size sits whole on the GPU with its draft:**
  22.1 GB with GLM-OCR, which is what `gpu_gb` had estimated (21.2 measured
  without the draft, plus the 0.9 GB it took on the Mac). Loaded after
  GLM-OCR, `--fit` left 8 layers' experts in system memory (it had to cut
  2.4 GB; 6 layers and 1.6 GB without the draft). Both children log
  `offloaded 42/42 layers to GPU`; only `42 layers ( 8 overflowing)` in the
  fit says where the experts went.
- **The draft on this GPU, GLM-OCR loaded first:** it accepted 80-97% of its
  guesses (2.6-3.0 tokens a pass) and wrote the two thinking replies (707 and
  1,257 tokens) 16-17% faster, but the three short replies (64-73 tokens) only
  5% faster, and it read every prompt at about half the speed, so those three
  took 10.7 s against 6.7 and the thinking replies the same time. In this
  order it also had two more layers' experts in system memory, so the
  difference is not the draft's alone; `gpu_check.py` now times the other
  order too, where both sit whole on the GPU. A load took 2-6 s longer with it
  (14.1 and 10.1 s against 8.1, loaded first).
- **Greedy replies changed:** four of the five text replies differed from the
  draftless run's (a mean of 64.8 against 64.7 bpm, a bold mark, both
  thinking replies); the photo's did not. On the Mac all were the same byte
  for byte. The placement differed here too. `newest` gave `pin`'s text
  replies byte for byte (its photo reply differed) and was no faster (98.4
  against 99.6 tokens a second), so the pin stays.
- **Thinking:** no request failed in any variant. Neither thinking reply
  reached the 2,048-token budget, so the stop was not exercised on this GPU;
  it was on the Mac (2026-12-09). `gpu_check.py` now asks at high effort.
- **`cpu`:** 23.0 GB at peak (21,308 MiB for the large size, 2,265 for
  GLM-OCR) against Q4_K_M's 29.0, 10.5 tokens a second written and 38-42
  read, and 264 s for the photo read by the large size itself. `cpu_gb` in
  `config.llm.yaml` is now this figure.
- **`gpu_stack_check.sh`:** the setup page judged all three sizes to fit on
  the GPU and suggested the large size. `mirobody doctor --probe` passed every
  check for each size on its second run; on the first, the vision line read
  FAIL (HTTP 500, "image input is not supported") for both text-only sizes,
  sent an image before the router could say they do not see, which
  `dispatch.vision_extract` now asks again once the model has loaded. Saved
  through `POST /api/setup`, the call the page makes, the router loaded the
  large size and then GLM-OCR (the app logged `waited for the answering model
  before the reader: ... status=loaded duration_ms=18033`), and the GPU held
  22,579 MiB.

### RTX 4090, 2026-12-09

One machine: an RTX 4090 (24 GB, driver 595.112), an i9-13900F (32 threads)
and 62 GB of memory, on Linux, with llama.cpp v1.1.1 unless a row says
otherwise. The checkout predates the large size's switch to UD-IQ3_XXS:
the large rows of `pin`, `ngl99`, `newest`, `half-experts` and
`cpu` are ggml-org's Q4_K_M, and `iq3` is UD-IQ3_XXS without the MTP draft and
thinking budget it now ships with, neither of which ran on this GPU. GPU
memory is `nvidia-smi` for both models after the photo; speeds are the mean of
three short requests.

| Size, build | GPU memory beside GLM-OCR | Experts | Writes | Reads a prompt | A photo through GLM-OCR |
| --- | ---: | --- | ---: | ---: | ---: |
| Small, MiniCPM5-2B Q8_0 | 7.7 GB | dense | 220 tok/s | 23,400 tok/s | 1.6 s |
| Medium, MiniCPM5-15B-A2.5B Q4_K_M | 13.4 GB | all on the GPU | 241 tok/s | 12,700 tok/s | 1.7 s |
| Large, UD-IQ3_XXS, GLM-OCR loaded first | 20.3 GB | 1.6 GB in system memory | 97 tok/s | 1,000 tok/s | 1.7 s |
| Large, Q4_K_M, GLM-OCR loaded first | 20.3 GB | some in system memory | 72 tok/s | 300 tok/s | 1.9 s |

- **The large size fits a 24 GB GPU as UD-IQ3_XXS, and only when it loads
  first.** Loaded before GLM-OCR it sat entirely on the GPU, 21.2 GB with
  GLM-OCR before any request. Loaded after, `--fit` moved 1.6 GB of its
  experts to system memory: the preset's `fit-target = 4096` keeps 4 GiB free
  for GLM-OCR, which by then already held its 3 GB. Q4_K_M did not fit in
  either order (22.4 GB with experts in system memory when loaded first).
- **UD-IQ3_XXS is the faster large size here too**, with experts in system
  memory: 97 against 72 tokens a second written, 1,000 against 300 read, and a
  report photo read by the model itself in 10.1 against 19.6 s.
- **`ngl99`:** the large size did not load, as 1.6.4 would have shipped it;
  the small and medium sizes were unchanged.
- **`newest` (b13043):** within 5 % of v1.1.1 (75 against 72 tokens a second
  for the large size, the others equal), so the pin stays.
- **`half-experts`:** half the experts in system memory cost the large size
  15 % (61 tokens a second) and the medium 72 % (68). **`moe-cache`**, a 2 GiB
  GPU cache of those experts on top, was slower still for the large size
  (42), so it is not shipped.
- **`cpu`**, no GPU, 32 threads: the small and medium sizes wrote 18 tokens a
  second and read 55-58, at 7.3 and 18.2 GB; the large (Q4_K_M) wrote 11.5
  and read 32, at 29.0 GB. GLM-OCR took 198 s for the photo, and the large
  size 290 s reading it itself.
- **`gpu_stack_check.sh`:** `deploy.sh` printed `This machine: NVIDIA GeForce
  RTX 4090 (24 GB), 62 GB of memory`, and `mirobody doctor --probe` passed
  every check for each size.

`gpu_gb` in `config.llm.yaml` is each size's GPU memory just after loading,
answering model first (7.2, 12.9 and 21.2 GB; a photo then added 0.5-0.8 GB),
with the 0.9 GB the MTP draft took on the Mac added for the large size;
`cpu_gb` is the `cpu` peak above. With them the setup page suggests the large
size for this machine. It suggests the same with GLM-OCR loaded first, when the
large size runs with some experts in system memory.
