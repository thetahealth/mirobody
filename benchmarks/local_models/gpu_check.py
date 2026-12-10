#!/usr/bin/env python3
"""Each local size on this machine's NVIDIA GPU, in llama.cpp's own Docker
image, as the `local` profile runs it: whether it loads beside GLM-OCR, how
much GPU and system memory each model takes, where llama.cpp put a mixture of
experts' experts, and how fast it reads and writes.

    python3 benchmarks/local_models/gpu_check.py                 # the default variants
    python3 benchmarks/local_models/gpu_check.py --variants pin,ngl99 --sizes large
    python3 benchmarks/local_models/gpu_check.py --list           # what each variant is
    python3 benchmarks/local_models/gpu_check.py --variants pin,no-mtp,newest,cpu --sizes large
                                                                  # the large size's MTP draft and thinking budget

Needs Docker with the NVIDIA Container Toolkit and python3; nothing from the
app (standard library only). The models download once into the Docker volume
`--volume` names, by default the one the `local` profile of this checkout
uses (`mirobody_mirobody_models` for a checkout called mirobody), so the stack
finds them. HF_ENDPOINT in the environment is passed on. Writes one directory under --out with a JSON per variant, the router's log
and the machine, and a .tar.gz of it next to it. The prompts are synthetic;
nothing in the output is about a person.
"""

from __future__ import annotations

import argparse
import ast
import base64
import hashlib
import json
import os
import platform
import re
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "mirobody" / "utils" / "config"))
import hardware  # standard library only, as deploy.sh runs it

SIZES = {"small": "minicpm5-2b", "medium": "minicpm5-15b-a2.5b", "large": "qwen4-35b-a3b"}
OCR = "glm-ocr"
CONTAINER = "mirobody-gpu-check"
PORT = 18091
URL = f"http://127.0.0.1:{PORT}"
PHOTO = ROOT / "demo" / "upload" / "you_checkup_photo_zh_2024-04.jpg"   # synthetic
REPEATS = 3
MAX_TOKENS = 400
LOAD_TIMEOUT_S = 3 * 3600   # a first load downloads the model


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def sh(cmd: list[str], timeout: float = 120, check: bool = False) -> str:
    try:
        done = subprocess.run(cmd, capture_output=True, encoding="utf-8", timeout=timeout, check=False)
    except FileNotFoundError:
        if check:
            raise
        return ""
    if check and done.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd[:3])}: {done.stderr.strip()[-500:]}")
    return done.stdout


def http(path: str, body: dict | None = None, timeout: float = 30) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(URL + path, data, {"Content-Type": "application/json"} if data else {})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))   # never through a proxy
    with opener.open(req, timeout=timeout) as r:
        return json.load(r)


# ---------------------------------------------------------------------------
# Variants: which image and which preset

def preset_text(kind: str) -> str:
    gpu = (ROOT / "docker" / "local-models.ini").read_text(encoding="utf-8")
    cpu = (ROOT / "docker" / "local-models-cpu.ini").read_text(encoding="utf-8")
    text = cpu if kind == "cpu" else gpu
    # Child logs at debug level: the buffer sizes and the layer and expert
    # placement are printed there, not at the default level.
    text = text.replace("[*]\n", "[*]\nlog-verbosity = 4\n", 1)
    if kind == "ngl99":
        text = text.replace("[*]\n", "[*]\nngl = 99\n", 1)
    if kind == "half-experts":
        # As a GPU with less memory would place them: half the layers' experts on the CPU.
        text = _add(text, "minicpm5-15b-a2.5b", "n-cpu-moe = 14")
        text = _add(text, "qwen4-35b-a3b", "n-cpu-moe = 20")
    if kind == "moe-cache":
        text = _add(text, "qwen4-35b-a3b", "n-cpu-moe = 20\nmoe-cache-mib = 2048")
    if kind == "no-mtp":
        draft = "spec-type = draft-mtp\nspec-draft-n-max = 2\n"
        assert draft in text
        text = text.replace(draft, "", 1)
    return text


def _add(text: str, section: str, lines: str) -> str:
    head = f"[{section}]\n"
    assert head in text, section
    return text.replace(head, head + lines + "\n", 1)


def variants(pin: str, newest: str) -> dict[str, dict]:
    cuda = "ghcr.io/ggml-org/llama.cpp:server-cuda-{}"
    out = {
        "pin": {"image": cuda.format(pin), "preset": "gpu", "gpu": True, "sizes": list(SIZES),
                "what": f"the branch's preset on the pinned build ({pin})"},
        "ngl99": {"image": cuda.format(pin), "preset": "ngl99", "gpu": True, "sizes": ["medium", "large"],
                  "what": "the same with ngl = 99, as 1.6.4 shipped: --fit cannot move experts"},
        "newest": {"image": cuda.format(newest), "preset": "gpu", "gpu": True, "sizes": list(SIZES),
                   "what": f"the branch's preset on a newer build ({newest}), for its CUDA work on qwen4exp"},
        "half-experts": {"image": cuda.format(pin), "preset": "half-experts", "gpu": True, "sizes": ["medium", "large"],
                         "what": "half the MoE layers' experts on the CPU (n-cpu-moe), as on a smaller GPU"},
        "moe-cache": {"image": cuda.format(pin), "preset": "moe-cache", "gpu": True, "sizes": ["large"],
                      "what": "half-experts for large plus a 2 GiB GPU cache of CPU experts (--moe-cache-mib)"},
        "no-mtp": {"image": cuda.format(pin), "preset": "no-mtp", "gpu": True, "sizes": ["large"],
                   "what": "large without its MTP draft, for what the draft gains on this GPU"},
        "cpu": {"image": f"ghcr.io/ggml-org/llama.cpp:server-{pin}", "preset": "cpu", "gpu": False,
                "sizes": list(SIZES), "what": "the local-cpu profile: no GPU, docker/local-models-cpu.ini"},
    }
    return out


# ---------------------------------------------------------------------------
# The router container

def start(variant: dict, preset: Path, volume: str, logfile: Path) -> None:
    sh(["docker", "rm", "-f", CONTAINER])
    cmd = ["docker", "run", "-d", "--name", CONTAINER, "-p", f"127.0.0.1:{PORT}:8080",
           "-e", "LLAMA_CACHE=/models", "-v", f"{volume}:/models",
           "-v", f"{preset}:/presets/local-models.ini:ro",
           "-v", f"{ROOT / 'docker' / 'minicpm5-2b.jinja'}:/app/docker/minicpm5-2b.jinja:ro"]
    for name in ("HF_ENDPOINT", "MODEL_ENDPOINT"):
        if os.environ.get(name):
            cmd += ["-e", f"{name}={os.environ[name]}"]
    if variant["gpu"]:
        cmd += ["--gpus", "all"]
    cmd += [variant["image"], "--models-preset", "/presets/local-models.ini", "--models-max", "2",
            "--no-models-autoload", "--host", "0.0.0.0", "--port", "8080"]
    sh(cmd, timeout=3600, check=True)   # pulls the image the first time
    t0 = time.monotonic()
    while time.monotonic() - t0 < 300:
        try:
            http("/models")
            return
        except (urllib.error.URLError, ConnectionError, OSError):
            time.sleep(2)
    raise RuntimeError("the router did not answer in 300 s: " + sh(["docker", "logs", "--tail", "40", CONTAINER]))


def stop(logfile: Path) -> None:
    logfile.write_text("\n".join(log_lines()) + "\n", encoding="utf-8")
    sh(["docker", "rm", "-f", CONTAINER])


def status() -> dict[str, str]:
    return {m["id"]: (m.get("status") or {}).get("value", "") for m in http("/models").get("data") or []}


def unload_all() -> None:
    for model, s in status().items():
        if s in ("loaded", "loading"):
            http("/models/unload", {"model": model})
    t0 = time.monotonic()
    while any(s in ("loaded", "loading", "unloading") for s in status().values()) and time.monotonic() - t0 < 180:
        time.sleep(2)
    time.sleep(3)


def load(model: str) -> dict:
    """Until the router says loaded. A child that exits while loading (out of
    GPU memory) goes back to `unloaded`, not `failed`, so `unloaded` after the
    load had started, or 30 s after asking, is a failure."""
    t0 = time.monotonic()
    http("/models/load", {"model": model})
    last, started = 0.0, False
    while True:
        s = status().get(model, "missing")
        started = started or s not in ("unloaded", "missing")
        if s == "loaded" or s == "failed" or (s == "unloaded" and (started or time.monotonic() - t0 > 30)):
            return {"status": s, "load_s": round(time.monotonic() - t0, 1)}
        if time.monotonic() - t0 > LOAD_TIMEOUT_S:
            return {"status": f"timeout ({s})", "load_s": round(time.monotonic() - t0, 1)}
        if time.monotonic() - last > 60:
            log(f"  {model}: {s}, {round(time.monotonic() - t0)} s")
            last = time.monotonic()
        time.sleep(2)


# ---------------------------------------------------------------------------
# What it holds

def gpu_used_mib() -> list[int]:
    out = sh(["nvidia-smi", "--query-gpu=memory.used", "--format=csv,noheader,nounits"])
    return [int(x) for x in re.findall(r"\d+", out)]


def processes() -> dict[str, dict]:
    """Per loaded model (its child's --alias): GPU memory from nvidia-smi and
    resident memory, both by host PID, which a container's processes have on
    Linux. Only this check's container: another model server on the machine
    (a Mirobody stack's) would otherwise be counted as one of its models."""
    gpu = {}
    for line in sh(["nvidia-smi", "--query-compute-apps=pid,used_memory", "--format=csv,noheader,nounits"]).splitlines():
        parts = [p.strip() for p in line.split(",")]
        if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
            gpu[int(parts[0])] = gpu.get(int(parts[0]), 0) + int(parts[1])
    listing = sh(["docker", "top", CONTAINER, "-eo", "pid,rss,args"]).splitlines()[1:]
    out = {}
    for line in listing or sh(["ps", "-eo", "pid=,rss=,args="]).splitlines():
        parts = line.split(None, 2)
        if len(parts) < 3 or not parts[0].isdigit() or "llama-server" not in parts[2]:
            continue
        alias = re.search(r"--alias\s+(\S+)", parts[2])
        if alias:
            pid = int(parts[0])
            out[alias.group(1)] = {"pid": pid, "rss_mib": round(int(parts[1]) / 1024), "gpu_mib": gpu.get(pid)}
    return out


def placement(logtext: str, since: int) -> dict[str, list[str]]:
    """The child log lines that say where weights went, by child port."""
    keep = re.compile(r"loading model '|offloaded \d+/\d+ layers|model buffer size|KV buffer size|"
                      r"compute buffer size|llama_params_fit|fit_params|n_cpu_moe|projected|cannot meet|"
                      r"overflowing\)|exps.*CPU|cannot fit|out of memory|failed to allocate|CUDA error", re.I)
    out: dict[str, list[str]] = {}
    for line in logtext.splitlines()[since:]:
        if keep.search(line):
            port = re.match(r"\[(\d+)\]", line)
            out.setdefault(port.group(1) if port else "router", []).append(line[:300])
    return out


def overflowing(where: dict[str, list[str]]) -> dict[str, int]:
    """Layers whose experts --fit left in system memory, by model. llama.cpp
    prints `offloaded 42/42 layers to GPU` either way: on an RTX 4090 the large
    size loaded after GLM-OCR said so with 8 layers' experts on the CPU, and
    the report read it as all on the GPU (2026-12-10). Only the fit's last
    line, `42 layers ( 8 overflowing)`, says where they went."""
    out: dict[str, int] = {}
    for lines in where.values():
        model = next((m.group(1) for line in lines if (m := re.search(r"loading model '([^']+)'", line))), None)
        counts = [int(m.group(1)) for line in lines if (m := re.search(r"\(\s*(\d+) overflowing\)", line))]
        if model:
            out[model] = counts[-1] if counts else 0
    return out


def log_lines() -> list[str]:
    done = subprocess.run(["docker", "logs", CONTAINER], capture_output=True, encoding="utf-8", timeout=300)
    return (done.stdout + done.stderr).splitlines()


# ---------------------------------------------------------------------------
# Requests

def messages(rep: int) -> list[dict]:
    """benchmarks/local_models/speed.py's request: 31 days of readings and a
    three-part question, different numbers each time so no prefix is reused."""
    import random
    rng = random.Random(100 + rep)
    rows = [{"date": f"2026-07-{d:02d}", "resting_hr": rng.randint(55, 72), "steps": rng.randint(2000, 14000),
             "sleep_min": rng.randint(330, 500)} for d in range(1, 32)]
    tool = json.dumps({"indicator": "daily summary", "unit": {"resting_hr": "bpm", "sleep_min": "min"}, "rows": rows})
    return [{"role": "system", "content": "You are a health-data assistant. Answer only from the tool result."},
            {"role": "user", "content": f"Request {rep}. Tool result:\n{tool}\n\nWhat was my average resting heart "
                                        "rate in July 2026, which day had the most steps, and how long did I sleep "
                                        "on average? Answer in three short sentences."}]


def chat(model: str, msgs: list[dict], max_tokens: int, extra: dict | None = None) -> dict:
    t0 = time.monotonic()
    body = {"model": model, "messages": msgs, "max_tokens": max_tokens, "temperature": 0, "seed": 7, **(extra or {})}
    try:
        r = http("/v1/chat/completions", body, timeout=1800)
    except (urllib.error.URLError, OSError) as e:
        return {"error": type(e).__name__, "wall_s": round(time.monotonic() - t0, 1)}
    t = r.get("timings") or {}
    message = (r.get("choices") or [{}])[0].get("message") or {}
    text, thought = message.get("content") or "", message.get("reasoning_content") or ""
    # The digest compares whole replies across variants and load orders. A
    # draft (MTP) keeps only tokens the model would choose, and on Metal no
    # greedy reply changed (2026-12-09); on an RTX 4090 four of five did, in a
    # digit or a bold mark, between runs that also had different numbers of
    # layers' experts on the CPU (2026-12-10). The same request in both load
    # orders of one variant says whether placement alone changes a reply.
    return {"wall_s": round(time.monotonic() - t0, 2), "prompt_tokens": t.get("prompt_n"),
            "prompt_tok_s": round(t.get("prompt_per_second") or 0, 1), "generated_tokens": t.get("predicted_n"),
            "gen_tok_s": round(t.get("predicted_per_second") or 0, 1), "chars": len(text),
            "reasoning_chars": len(thought), "sha1": hashlib.sha1((thought + text).encode()).hexdigest()[:12],
            "head": text[:160]}


def ocr_prompt() -> str:
    tree = ast.parse((ROOT / "mirobody" / "documents" / "ocr.py").read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(getattr(t, "id", "") == "OCR_PROMPT" for t in node.targets):
            return ast.literal_eval(node.value)
    raise RuntimeError("OCR_PROMPT not found")


def photo(model: str, extra: dict | None = None) -> dict:
    data = base64.b64encode(PHOTO.read_bytes()).decode()
    msgs = [{"role": "user", "content": [{"type": "text", "text": ocr_prompt()},
                                         {"type": "image_url", "image_url": {"url": f"data:image/jpeg;base64,{data}"}}]}]
    return chat(model, msgs, 2048, extra)


def median(rows: list[dict], key: str) -> float | None:
    vals = sorted(r[key] for r in rows if isinstance(r.get(key), (int, float)))
    return vals[len(vals) // 2] if vals else None


# ---------------------------------------------------------------------------

def check_size(size: str, variant: dict) -> dict:
    agent = SIZES[size]
    unload_all()
    base = gpu_used_mib() if variant["gpu"] else []
    since = len(log_lines())
    r: dict = {"agent": agent, "gpu_idle_mib": base}
    # A document loads the reader, a question the answering model: reader first here, agent first below.
    r["load"] = {OCR: load(OCR), agent: load(agent)}
    loaded = all(v["status"] == "loaded" for v in r["load"].values())
    time.sleep(5)
    r["held"] = processes()
    r["gpu_used_mib"] = gpu_used_mib() if variant["gpu"] else []
    if loaded:
        r.update(measure(agent, size, variant))
        r["held_after"] = processes()
        r["gpu_used_after_mib"] = gpu_used_mib() if variant["gpu"] else []
    r["placement"] = placement("\n".join(log_lines()), since)
    r["overflowing"] = overflowing(r["placement"])
    if not variant["gpu"]:
        return r
    # The other order, the one the setup page loads in: the answering model
    # first, then a document's reader, which with --fit is where fit-target has
    # to have left it room. The same requests again, since only in this order
    # does the large size sit whole on a 24 GB GPU with or without its draft:
    # in the order above the draft's 0.9 GB moved two more layers' experts to
    # the CPU, so its speed there is not the draft's alone (2026-12-10).
    unload_all()
    since = len(log_lines())
    first: dict = {"load": {agent: load(agent), OCR: load(OCR)}}
    r["agent_first"] = first
    time.sleep(5)
    first["held"] = processes()
    first["gpu_used_mib"] = gpu_used_mib()
    if all(v["status"] == "loaded" for v in first["load"].values()):
        first.update(measure(agent, size, variant))
        first["held_after"] = processes()
        first["gpu_used_after_mib"] = gpu_used_mib()
    first["placement"] = placement("\n".join(log_lines()), since)
    first["overflowing"] = overflowing(first["placement"])
    return r


def measure(agent: str, size: str, variant: dict) -> dict:
    """Three timed requests, a photo, and for the large size on a GPU two with
    thinking on, against the models the router holds."""
    r: dict = {}
    no_think = {"chat_template_kwargs": {"enable_thinking": False}}
    r["requests"] = [chat(agent, messages(rep), MAX_TOKENS, no_think) for rep in range(REPEATS)]
    r["gen_tok_s"] = median(r["requests"], "gen_tok_s")
    r["prompt_tok_s"] = median(r["requests"], "prompt_tok_s")
    # On the CPU image the reader is the same model and the same threads for
    # every size, and one photo took 18 min on 4 threads of a loaded Mac
    # (2026-12-09): read it once, with the small size.
    if variant["gpu"] or size == "small":
        r["ocr_photo"] = photo(OCR)
    if size == "large":
        r["agent_photo"] = photo(agent, no_think)
    if size == "large" and variant["gpu"]:
        # Thinking on: at low effort, as the app asks (config.llm.yaml,
        # `local`), and at high effort, to reach the preset's reasoning-budget
        # of 2,048 tokens: at the template's own effort the reply on an RTX 4090
        # was 1,257 tokens in all and never got there (2026-12-10). A template
        # that refuses the request answers HTTP 500.
        r["thinking_low"] = chat(agent, messages(10), 6144,
                                 {"chat_template_kwargs": {"enable_thinking": True, "reasoning_effort": "low"}})
        r["thinking_high"] = chat(agent, messages(11), 6144,
                                  {"chat_template_kwargs": {"enable_thinking": True, "reasoning_effort": "high"}})
    return r


def machine_facts() -> dict:
    facts = {"detected": json.loads(hardware.detect().to_env()), "python": platform.python_version(),
             "kernel": platform.release(), "docker": sh(["docker", "version", "--format", "{{.Server.Version}}"]).strip(),
             "nvidia_smi": sh(["nvidia-smi", "--query-gpu=name,memory.total,driver_version", "--format=csv"]).strip(),
             "cpu": sh(["sh", "-c", "lscpu | grep -E 'Model name|^CPU\\(s\\)|Thread|Socket' || true"]).strip(),
             "memory": sh(["sh", "-c", "grep -E 'MemTotal|MemAvailable|SwapTotal' /proc/meminfo || true"]).strip(),
             "checkout": sh(["git", "-C", str(ROOT), "log", "-1", "--format=%h %s"]).strip()}
    machine = hardware.Machine.from_env(json.dumps(facts["detected"]))
    if machine:
        facts["describe"] = hardware.describe(machine)
        facts["runs_on"] = hardware.runs_on(machine)
    return facts


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--variants", default="pin,ngl99,newest,half-experts,cpu")
    ap.add_argument("--sizes", default="", help="limit every variant to these sizes, e.g. large")
    ap.add_argument("--pin", default="v1.1.1", help="the build compose.yaml pins")
    ap.add_argument("--newest", default="b13043", help="a newer build to compare; ghcr.io has images for some builds only")
    # Compose names the stack's volume after its project, the checkout's
    # directory as deploy.sh normalises it: the models this downloads are then
    # the ones `COMPOSE_PROFILES=local ./deploy.sh` loads.
    project = os.environ.get("COMPOSE_PROJECT_NAME") or re.sub(r"[^a-z0-9_-]", "", ROOT.name.lower())
    ap.add_argument("--volume", default=f"{project}_mirobody_models")
    ap.add_argument("--out", default=str(Path.home() / "mirobody-gpu-check"))
    ap.add_argument("--list", action="store_true")
    args = ap.parse_args(argv)
    table = variants(args.pin, args.newest)
    if args.list:
        for name, v in table.items():
            print(f"{name:13s} {v['image']:50s} {','.join(v['sizes']):18s} {v['what']}")
        return 0
    chosen = [v.strip() for v in args.variants.split(",") if v.strip()]
    unknown = [v for v in chosen if v not in table]
    if unknown:
        ap.error(f"unknown variants {unknown}; --list shows them")
    out = Path(args.out) / time.strftime("%Y%m%d-%H%M%S")
    (out / "presets").mkdir(parents=True)
    facts = machine_facts()
    (out / "machine.json").write_text(json.dumps(facts, indent=2, ensure_ascii=False), encoding="utf-8")
    log(f"machine: {facts.get('describe')}; writing to {out}")
    for name in chosen:
        variant = dict(table[name], name=name)
        sizes = [s for s in variant["sizes"] if not args.sizes or s in args.sizes.split(",")]
        if not sizes:
            continue
        preset = out / "presets" / f"{name}.ini"
        preset.write_text(preset_text(variant["preset"]), encoding="utf-8")
        result: dict = {"variant": variant, "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "sizes": {}}
        path = out / f"{name}.json"
        log(f"{name}: {variant['image']} ({variant['what']})")
        try:
            start(variant, preset, args.volume, out / f"{name}.router.log")
            result["version"] = sh(["docker", "exec", CONTAINER, "/app/llama-server", "--version"]).strip() or \
                subprocess.run(["docker", "exec", CONTAINER, "/app/llama-server", "--version"],
                               capture_output=True, encoding="utf-8").stderr.strip()
            result["devices"] = subprocess.run(["docker", "exec", CONTAINER, "/app/llama-server", "--list-devices"],
                                               capture_output=True, encoding="utf-8").stdout.strip()
            for size in sizes:
                log(f"{name}: {size}")
                result["sizes"][size] = check_size(size, variant)
                s = result["sizes"][size]
                log(f"{name}: {size} {json.dumps({k: s.get(k) for k in ('load', 'gpu_used_mib', 'gen_tok_s', 'prompt_tok_s')})}")
                path.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
        except Exception as e:  # keep what was measured, say why it stopped, go on to the next variant
            result["error"] = f"{type(e).__name__}: {e}"[:2000]
            log(f"{name}: stopped: {result['error'][:300]}")
        finally:
            result["finished"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
            path.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
            try:
                stop(out / f"{name}.router.log")
            except Exception as e:  # the container may never have started
                log(f"{name}: no router log: {type(e).__name__}")
    archive = out.with_suffix(".tar.gz")
    with tarfile.open(archive, "w:gz") as tar:
        tar.add(out, arcname=out.name)
    log(f"done: {archive}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
