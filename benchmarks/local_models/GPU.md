# The local sizes on an NVIDIA GPU

[`gpu_check.py`](gpu_check.py) and [`gpu_stack_check.sh`](gpu_stack_check.sh)
answer what the 100 questions in this directory do not: on a machine with an
NVIDIA GPU, does each size load beside GLM-OCR, how much GPU and system memory
does it take, where does llama.cpp put a mixture of experts' experts when the
GPU is short, and how fast does it read and write. Their figures are what
`gpu_gb`, `ram_gb` and `cpu_gb` in `config.llm.yaml` (`LOCAL_SETUP` tiers)
should say, and those decide which size the setup page suggests
([`mirobody/utils/config/hardware.py`](../../mirobody/utils/config/hardware.py)).

## What the machine needs

- Linux, or WSL 2, with an NVIDIA driver for CUDA 12.8 (570 or later): the
  `server-cuda` images are built on CUDA 12.8.1.
- Docker with the NVIDIA Container Toolkit:
  `docker run --rm --gpus all ubuntu nvidia-smi` prints the GPU.
- `python3` (3.9 or later) and `git` with Git LFS. Nothing from the app is
  installed on the host.
- About 90 GB free for Docker: two CUDA images of 2.7 GB, the CPU image, and
  the models (small 4.1, medium 10.6, large 34.9 GB; the optional `iq3`
  variant adds about 25 GB), plus the app image `gpu_stack_check.sh` builds.
- ghcr.io and huggingface.co. Where Hugging Face is unreachable, export
  `HF_ENDPOINT=https://<mirror>` first; where PyPI is slow, `PIP_INDEX_URL`.

## Run

Stop anything else using the GPU first, a Mirobody stack's model service
included (`docker compose stop llama`): the figures are what each size takes
alone beside GLM-OCR.

```bash
git fetch origin && git checkout <branch under test> && git pull && git lfs pull
python3 -I mirobody/utils/config/hardware.py        # should name the GPU and the memory
python3 benchmarks/local_models/gpu_check.py --list # the variants
python3 benchmarks/local_models/gpu_check.py        # pin, ngl99, newest, half-experts, cpu
bash benchmarks/local_models/gpu_stack_check.sh     # after gpu_check.py: deploys this checkout
```

`gpu_check.py` starts one llama.cpp router container per variant on port
18091, loads GLM-OCR and then each size's answering model, and the other way
round; it records the router's status, `nvidia-smi` per process, resident
memory, the child logs that say where weights went, three timed requests, and
one photo through GLM-OCR (and through the large size, which reads photos).
The first run downloads the models, which can take an hour or more. Add
`--variants iq3,moe-cache` to also try the large size as unsloth's UD-IQ3_XXS
and with a GPU cache of CPU experts.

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
suggests, and `mirobody doctor --probe` with each size answering. It uses the
checkout's `.env`: run it on a checkout made for the test.

## Results

Each script writes a directory under `~/mirobody-gpu-check/` and a `.tar.gz`
of it. The prompts and the photo are synthetic; the files describe the
machine (GPU, CPU, memory, driver) and the checkout, nothing about a person.
