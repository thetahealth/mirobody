<a id="running-on-your-own-machine-with-no-api-key"></a>

# Run models locally

**English** · **[中文](local-models.zh-CN.md)** · **[日本語](local-models.ja.md)**

Run Mirobody's models on your own machine to keep document processing and
questions local, without a model API key. The first start downloads model
weights; later starts reuse the cache.

Mirobody connects to [llama.cpp](https://github.com/ggml-org/llama.cpp) through
its OpenAI-compatible `llama-server` API. One model answers questions and
writes summaries; GLM-OCR-0.9B reads report images and scanned pages.

<a id="quick-start"></a>

## Choose your setup

| Platform | Model service | Requirements |
| --- | --- | --- |
| Windows, Linux or macOS without a GPU | Docker Compose with `local-cpu` | 16 GB RAM; at least 8 GB allocated to Docker |
| Mac with Apple silicon | Native `llama-server` | 16 GB RAM for the default model |
| Linux or Windows with an NVIDIA GPU | Docker Compose with `local` | A compatible GPU; NVIDIA Container Toolkit on Linux |
| Windows with an Intel, AMD or NVIDIA GPU | Native Vulkan `llama-server` | A Windows checkout and the matching llama.cpp build |

CPU responses can take minutes. For a Mac, running llama.cpp directly on the
host allows it to use the GPU; a Mac Docker container cannot use that GPU.

<a id="choose-a-size"></a>

## Choose a model

| Setup option | Answering model | Model download, including OCR | Hardware |
| --- | --- | --- | --- |
| **Small**, the default | MiniCPM5-2B, Q8_0 | About 4.1 GB | 16 GB RAM; no GPU required |
| **Medium** | MiniCPM5-15B-A2.5B, Q4_K_M | About 10.6 GB | A 24 GB Mac or an NVIDIA GPU with 16 GB VRAM; without a GPU, about 18 GB for Docker |
| **Large** | Qwen4-35B-A3B, UD-IQ3_XXS | About 31.0 GB | A 48 GB Mac, or an NVIDIA GPU with 24 GB VRAM and 32 GB RAM |

All three use GLM-OCR for documents. The two MiniCPM models receive a chat
photo's OCR text; Qwen4-35B-A3B can also inspect the image. Medium is the step up
when the default is not accurate enough and the machine has room: on the
100 evaluation questions it answered 95 correctly after review to the small
size's 88, and stored 16 of 18 handwritten values where the small size stored
none, at 1.7 times the answer time and about 4 GB more memory (12.3 against
8.2 GB at peak). Large is for a machine with memory to spare: on 30 of those
questions it answered 29 correctly to the medium size's 28, in a median 31
seconds against 47, holding 24.3 GB at peak against 10.7. It drafts with its
own multi-token-prediction head, which on the Mac took 12% off the answer
time, and its thinking is kept to low effort and 2,048 tokens. Its answers
were measured on a 48 GB Mac. On an RTX 4090 with 24 GB, all three sizes load
on the GPU beside GLM-OCR. The large size, draft included, sits whole on the
GPU whether it loads before or after GLM-OCR (choosing a size on the setup
page unloads the others first): 22 GB with GLM-OCR. There
the draft wrote 30% faster and thinking replies took a third less time, for
prompts read 6% slower ([GPU.md](../benchmarks/local_models/GPU.md)). See
[model-choice.md](model-choice.md) for model comparisons and the
[benchmark records](../benchmarks/local_models/README.md) for measurements.

**Which size suits this machine.** `./deploy.sh` asks the machine what it
has: an Apple-silicon Mac's memory, NVIDIA and AMD GPUs with their memory,
and the system memory. It prints `This machine: …` and the setup page marks
the size that suits it: the largest that runs entirely on the GPU (or on the
Mac), else the largest that runs with some of its experts in system memory,
else the smallest. An AMD GPU on Linux is named but not counted: the
Compose service there uses NVIDIA GPUs only, so the sizes are fitted to the
CPU container. Medium and Large are mixtures of experts that work only
about 2.5B and 3B parameters per token, so when the GPU is too small,
llama.cpp keeps some expert weights in system memory and runs them on the
CPU: the answers are the same, slower. To see what it finds without
deploying, run `python3 -I mirobody/kernel/infra/config/hardware.py`.

<a id="start-the-models"></a>

## Start the model service

Run these commands from the repository root, where `deploy.sh` is located.
The presets use relative paths, including `docker/minicpm5-2b.jinja`.
`--models-max 2` keeps the answering model and OCR model loaded; switching the
answering model unloads the previous one.

### Docker on a CPU

```bash
COMPOSE_PROFILES=local-cpu ./deploy.sh
```

The script starts the app and models, saves `COMPOSE_PROFILES` in `.env`, and
sets `LOCAL_BASE_URL` and `LOCAL_OCR_BASE_URL` to `http://llama:8080/v1`.
Watch the initial download with `docker compose logs -f llama_cpu`.

For an existing deployment, use `docker compose --profile local-cpu up -d`
and add `COMPOSE_PROFILES=local-cpu` to `.env` so the model service returns
after `docker compose down` and a later `up`.

### Mac with Apple silicon

Start llama.cpp on the host. The medium size needs llama.cpp v1.1.1 or later;
if Homebrew installed an older one, run `brew upgrade llama.cpp`.

```bash
brew install llama.cpp
llama-server --models-preset docker/local-models.ini --port 8080 --models-max 2
```

### NVIDIA GPU with Docker

On Linux, install the NVIDIA Container Toolkit first. On Windows, use Docker
Desktop with its WSL 2 backend. Then run:

```bash
COMPOSE_PROFILES=local ./deploy.sh
```

`deploy.sh` prints `This machine: …` with the GPU it found. If it names
none, `nvidia-smi` on the host does not see the GPU either.

### Native Windows model service

The official winget package uses Vulkan and supports Intel, AMD and NVIDIA
GPUs on x64 and arm64. In PowerShell:

```powershell
winget install --id ggml.llamacpp
git clone https://github.com/thetahealth/mirobody.git C:\src\mirobody
cd C:\src\mirobody
llama-server --models-preset docker\local-models.ini --port 8080 --models-max 2
```

Use a Windows drive, not a `\\wsl.localhost\...` UNC working directory, and
keep this checkout on the same release as the app's WSL checkout. For CPU
execution, use `docker\local-models-cpu.ini` instead.

For CUDA builds, choose a llama.cpp release that supports your GPU and
install its matching runtime libraries. The medium size needs v1.1.1 or later.

Mirobody itself runs in Docker Desktop. Enable **Settings → Resources → WSL
integration**, then clone the repository in a WSL terminal and run
`./deploy.sh`. If Docker reports `permission denied`, run
`sudo usermod -aG docker $USER`, then `wsl --shutdown` from Windows.

For other Linux GPUs or a model service without Docker, use a matching
[llama.cpp release](https://github.com/ggml-org/llama.cpp/releases) and the same
`llama-server` command.

<a id="point-mirobody-at-them"></a>

## Connect Mirobody

Open the setup link from `./deploy.sh`, or **Settings → Model**, and choose
**100% on this machine**. Mirobody checks `host.docker.internal:8080`,
`llama:8080`, then `127.0.0.1:8080`. Select the models; the page verifies that
the server provides them, loads them and shows progress. The selection is
stored encrypted in the database.

Alternatively, set the addresses in `.env`:

```bash
LOCAL_BASE_URL=http://host.docker.internal:8080/v1
LOCAL_OCR_BASE_URL=http://host.docker.internal:8080/v1
```

Use `http://llama:8080/v1` for both addresses with the `local` or `local-cpu`
Compose profile. If both app and models run directly on the host, use
`http://127.0.0.1:8080/v1`.

Cloud-provider keys in `.env` take priority, and the setup page blocks the
local choice while they are present. Remove them, or explicitly set
`DEFAULT_MODEL=local`, `UTILS_VISION_MODEL=local-utils` and
`UTILS_TEXT_MODEL=local-utils`. The local deployment script does not copy
provider keys from your shell into `.env` and reports any already in the file.

After editing `.env`, run `docker compose up -d`. A restart does not reload it.

<a id="a-key-for-the-model-server"></a>

## Require a key on a host model server

A `llama-server` started on the host, as on a Mac or native Windows, answers
any program on the machine and any web page open in its browser, and such a
page can load or unload its models. Add `--api-key <key>` to the command
that starts it, on Windows too, and put the same value in `.env`:

```bash
llama-server --models-preset docker/local-models.ini --port 8080 --models-max 2 --api-key <key>
```

```bash
LOCAL_API_KEY=<key>
```

Any long random string works as `<key>`; `openssl rand -hex 32` prints one.
Then run `docker compose up -d`. Every local model entry sends it
(`server_key: LOCAL_API_KEY` in `config.llm.yaml`), and so do the setup page
and `mirobody doctor --probe`. Without it, a server started with a key answers
401 and the setup page asks for `LOCAL_API_KEY`. The Compose model services
publish no host port and need no key.

<a id="check-it"></a>

## Verify the connection

```bash
docker compose exec mirobody mirobody doctor --probe
```

This checks the selected models with real requests, including tool calling,
structured extraction, images and OCR.

<a id="when-it-does-not-work"></a>
<a id="without-a-gpu"></a>

## Troubleshooting

| Symptom | Action |
| --- | --- |
| No model server found | Start it on port 8080. On Linux, check the host networking note below. |
| The first question waits | Models may still be downloading. Check `docker compose logs -f llama_cpu`, or `llama` for the GPU service. |
| An upload fails with "still downloading or loading" | The model server has not finished loading that model. Wait until the setup page shows it ready, then upload the file again. "Failed to load" means the download did not finish or the file is damaged; the model server's log says which. |
| A photo reads **No readings** and says the vision model's text holds no number | The vision model described the photo instead of transcribing it, so it does not read images. Run `mirobody doctor --probe`; if `vision` fails, route `UTILS_VISION_MODEL` to a model that reads images ([model choice](model-choice.md)), then click **Reprocess** on the file. |
| The medium or large size does not load | The model server's log says `unknown model architecture: 'minicpm5_moe'` or `unknown pre-tokenizer type: 'qwen4'`: its llama.cpp is older than v1.1.1. Run `brew upgrade llama.cpp` on a Mac or install a newer release elsewhere; the Compose images are v1.1.1 already. |
| Docker runs out of memory | Allocate at least 8 GB in Docker Desktop, or use `colima start --memory 8`; about 18 GB for the medium size. CPU deployments use `docker/local-models-cpu.ini`; GPU deployments use `docker/local-models.ini`. |
| The log says `Is a directory` for the model preset | Check Docker can access the checkout. Colima shares the home directory by default; move the checkout there or add its path to `mounts`. |
| Downloads cannot reach Hugging Face | Set `HF_ENDPOINT=https://<mirror>` in `.env` for Compose, or in the shell that starts `llama-server`. |
| Local requests fail through a system proxy | Compose already exempts `pg`, `llama`, `localhost`, `127.0.0.1` and `host.docker.internal` from the proxy (`NO_PROXY`/`no_proxy` in `compose.yaml`), and keeps any `NO_PROXY`/`no_proxy` the host already sets rather than replacing it, so this should need nothing from you. Running `llama-server` directly, outside Compose: set `export NO_PROXY=localhost,127.0.0.1` in the calling shell yourself. This also applies to WSL inheriting a Windows proxy. |

The model cache is the Compose project's `mirobody_models` volume. A different
checkout or `COMPOSE_PROJECT_NAME` may create another cache and download again.
The images are pinned to llama.cpp v1.1.1 (build b12977). Override them with `LLAMA_CPU_IMAGE`
or `LLAMA_IMAGE` in `.env`, then run `docker compose up -d` if you need another
build or a registry mirror.

**Host networking on Linux:** `host.docker.internal` points to the Docker
bridge. A host model server must listen on that bridge address, for example
`--host 172.17.0.1`; use `ip -4 addr show docker0` to check it. Listening on
`0.0.0.0` exposes the model server to the network, without authentication
unless it was started with [a key](#a-key-for-the-model-server).
Docker Desktop and Colima on Mac can reach the host's default `127.0.0.1`
listener. The Compose model services need no host port and communicate on the
internal network. The app also binds to `127.0.0.1` by default. Before changing
`MIROBODY_BIND=0.0.0.0`, review [SECURITY.md](../SECURITY.md), especially the
public demo code `111111`.

<a id="other-models"></a>
<a id="other-servers"></a>

## Use a different model or server

Add a model to the llama.cpp preset, then select it on the setup page, or set:

```bash
LOCAL_MODEL=qwen4-35b-a3b
LOCAL_OCR_MODEL=glm-ocr
```

The server must advertise the model you select. Other OpenAI-compatible
servers can use the same address and model-name settings; inspect their
model list with `curl <address>/v1/models`. The `local` entry uses
`temperature: 0`; additional model-specific settings belong in the preset.
For cloud entries, the equivalent override is the entry's `model_env` variable
in `config.llm.yaml`, such as `OPENROUTER_CHAT_MODEL=anthropic/claude-opus-5.5`.
The setup page verifies a changed model with a real request before saving it.

For Ollama, set `OLLAMA_CONTEXT_LENGTH=65536` before `ollama serve` to avoid
`exceed_context_size_error` with Mirobody's prompts. Its `glm-ocr` has a known
termination issue in 0.34.1 and later
([issue](https://github.com/ollama/ollama/issues/18609)); keep document OCR on
llama.cpp while that issue remains.

For [Rapid-MLX](https://github.com/raullenchai/Rapid-MLX), an MLX model server
for Apple silicon, start it on the host with
`rapid-mlx serve qwen3.5-4b-4bit` (it listens on port 8000) and set
`LOCAL_BASE_URL=http://host.docker.internal:8000/v1` and
`LOCAL_MODEL=qwen3.5-4b-4bit`. Leave `LOCAL_OCR_BASE_URL` on llama.cpp's
address to keep GLM-OCR for documents.

<a id="the-document-reader"></a>
<a id="what-each-model-can-read-in-a-photo"></a>
<a id="things-that-behave-differently-from-a-hosted-model"></a>
<a id="how-a-document-is-read-whichever-model-reads-the-rest"></a>

## Documents, photos and calculations

GLM-OCR reads text and tables, not scenes such as meals or rashes. With the
default answering model, chat receives OCR text rather than the image and
asks for a description when there is no readable text. An image-capable
model such as Qwen4-35B-A3B can inspect a photo, but food estimates remain
approximate.

Both local and cloud setups use the same document pipeline: long reports are
processed by page, recognized tables are extracted by rules, and remaining
content goes to the text model. See [pipeline.md](pipeline.md) for the process
and [model-choice.md](model-choice.md#the-document-reader-glm-ocr-09b) for OCR
alternatives and their configuration.

Local models calculate over queried records with `code_exec` in Python when
the app can reach a Docker daemon, and in JavaScript inside the app otherwise;
see [Calculation in chat](python-analysis.md).
