"""What this machine has to run the local models on, and which size it fits.

A container cannot see this: on a Mac, Docker's VM reports its own memory and
no GPU, and on Linux only the llama container sees the GPU. So deploy.sh runs
this file on the host and writes the answer into .env as LOCAL_HARDWARE:

    python3 -I mirobody/kernel/infra/config/hardware.py --env

The app probes the machine itself only when it runs outside a container.
Standard library only: the host's python3 has none of the app's dependencies.
"""

from __future__ import annotations

import glob
import json
import os
import platform
import posixpath
import re
import shutil
import subprocess
import sys
from dataclasses import asdict, dataclass
from collections.abc import Callable, Iterable
from typing import Any

#: The variable deploy.sh writes and the app reads.
ENV_NAME = "LOCAL_HARDWARE"

Run = Callable[[list[str]], "str | None"]
Read = Callable[[str], "str | None"]

_TIMEOUT_SEC = 15.0
_GIB = 1024**3


@dataclass(frozen=True)
class Gpu:
    vendor: str  # nvidia | amd | intel | apple
    name: str
    memory_gb: float  # GiB; for Apple silicon this is all of the Mac's memory, shared with the CPU
    shared: bool = False


@dataclass(frozen=True)
class Machine:
    os: str  # darwin | linux | wsl | windows
    memory_gb: float  # GiB of system memory; under WSL, the WSL VM's (what Docker gets)
    gpus: tuple[Gpu, ...] = ()

    def to_env(self) -> str:
        return json.dumps(asdict(self), ensure_ascii=True, separators=(",", ":"))

    @classmethod
    def from_env(cls, text: str) -> Machine | None:
        try:
            data = json.loads(text)
            gpus = tuple(
                Gpu(str(g["vendor"]), str(g["name"]), float(g["memory_gb"]), bool(g.get("shared")))
                for g in data.get("gpus") or ()
            )
            return cls(str(data["os"]), float(data["memory_gb"]), gpus)
        except (ValueError, TypeError, KeyError, AttributeError):
            return None


# ---------------------------------------------------------------------------
# Asking the machine

def _run(cmd: list[str]) -> str | None:
    exe = shutil.which(cmd[0])
    if not exe:
        return None
    try:
        # errors="replace": powershell.exe answers WSL in the Windows code page
        # (cp936), and a decode error would escape as ValueError. Only ASCII
        # numbers and GPU names are read.
        done = subprocess.run([exe, *cmd[1:]], capture_output=True, encoding="utf-8", errors="replace",
                              timeout=_TIMEOUT_SEC, check=False)
    except (OSError, subprocess.SubprocessError):
        return None
    return done.stdout if done.returncode == 0 else None


def _read(path: str) -> str | None:
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            return f.read()
    except OSError:
        return None


def _gib(n_bytes: float) -> float:
    return round(n_bytes / _GIB, 1)


def parse_nvidia_smi(text: str) -> list[Gpu]:
    """`nvidia-smi --query-gpu=name,memory.total --format=csv,noheader,nounits`:
    one `NVIDIA GeForce RTX 4090, 24564` line per GPU, in MiB. A board that
    does not report its memory says `[N/A]` and is left out."""
    gpus = []
    for line in text.splitlines():
        name, _, total = line.rpartition(",")
        try:
            mib = float(total.strip())
        except ValueError:
            continue
        if name.strip():
            gpus.append(Gpu("nvidia", name.strip(), round(mib / 1024, 1)))
    return gpus


def amd_sysfs(read: Read = _read, cards: Iterable[str] | None = None, run: Run = _run) -> list[Gpu]:
    """AMD GPUs from the amdgpu driver's sysfs files, which are there without
    ROCm installed: `vendor` 0x1002 and `mem_info_vram_total` in bytes. Only
    the cards themselves are read, not their connectors (`card0-DP-1`)."""
    if cards is None:
        cards = sorted(glob.glob("/sys/class/drm/card*"))
    gpus = []
    # sysfs paths are POSIX paths on every host that has them; os.path on
    # Windows joined them with backslashes, so the test of this Linux-only
    # code found no card there (Windows verification, 2026-12-09).
    for card in cards:
        if not re.fullmatch(r"card\d+", posixpath.basename(card)):
            continue
        device = posixpath.join(card, "device")
        if (read(posixpath.join(device, "vendor")) or "").strip().lower() != "0x1002":
            continue
        try:
            total = int((read(posixpath.join(device, "mem_info_vram_total")) or "").strip())
        except ValueError:
            continue
        name = (read(posixpath.join(device, "product_name")) or "").strip()
        if not name:
            slot = posixpath.basename(posixpath.realpath(device))
            name = _lspci_name(run(["lspci", "-s", slot]) or "") or "AMD GPU"
        gpus.append(Gpu("amd", name, _gib(total)))
    return gpus


def _lspci_name(text: str) -> str:
    """`03:00.0 VGA compatible controller: Advanced Micro Devices, Inc. [AMD/ATI]
    Navi 31 [Radeon RX 7900 XT/7900 XTX/7900M] (rev c8)` -> the part after the
    vendor, which is the name a person knows the card by."""
    line = text.strip().splitlines()[0] if text.strip() else ""
    _, _, rest = line.partition(": ")
    rest = re.sub(r"\s*\(rev [0-9a-f]+\)$", "", rest)
    rest = re.sub(r"^Advanced Micro Devices, Inc\. \[AMD/ATI\]\s*", "", rest)
    return rest.strip()


#: Every display adapter Windows has installed, with the memory its driver
#: reports. Win32_VideoController's AdapterRAM is a 32-bit field and says 4 GB
#: for any larger card, so this reads the registry value the driver writes.
_WINDOWS_ADAPTERS = (
    "Get-ItemProperty 'HKLM:\\SYSTEM\\CurrentControlSet\\Control\\Class\\"
    "{4d36e968-e325-11ce-bfc1-08002be10318}\\0*' -ErrorAction SilentlyContinue | "
    "ForEach-Object { [pscustomobject]@{ name = $_.DriverDesc; vendor = $_.ProviderName; "
    "bytes = $_.'HardwareInformation.qwMemorySize'; bytes32 = $_.'HardwareInformation.MemorySize' } } | "
    "ConvertTo-Json -Compress"
)


def parse_windows_adapters(text: str) -> list[Gpu]:
    """The JSON `_WINDOWS_ADAPTERS` prints: one object, or a list of them.
    A driver may store the size as a number or as little-endian bytes."""
    try:
        data = json.loads(text) if text.strip() else []
    except ValueError:
        return []
    gpus = []
    for row in data if isinstance(data, list) else [data]:
        if not isinstance(row, dict) or not row.get("name"):
            continue
        size = row.get("bytes") or row.get("bytes32")
        if isinstance(size, list):
            size = int.from_bytes(bytes(int(b) & 0xFF for b in size), "little")
        try:
            size = int(size)
        except (TypeError, ValueError):
            continue
        provider = f"{row.get('vendor') or ''} {row['name']}".lower()
        vendor = next((v for k, v in (("nvidia", "nvidia"), ("advanced micro", "amd"), ("amd", "amd"),
                                      ("radeon", "amd"), ("intel", "intel")) if k in provider), "")
        if vendor and size > 0:
            gpus.append(Gpu(vendor, str(row["name"]).strip(), _gib(size)))
    return gpus


def _windows_memory_gb() -> float:
    import ctypes

    class _Status(ctypes.Structure):
        _fields_ = [("dwLength", ctypes.c_ulong), ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong)]

    status = _Status()
    status.dwLength = ctypes.sizeof(_Status)
    ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status))  # type: ignore[attr-defined]
    return _gib(status.ullTotalPhys)


def parse_meminfo(text: str) -> float:
    match = re.search(r"^MemTotal:\s+(\d+)\s+kB", text or "", re.M)
    return _gib(int(match.group(1)) * 1024) if match else 0.0


def _merge(first: list[Gpu], more: list[Gpu]) -> tuple[Gpu, ...]:
    """`more` adds the vendors `first` did not already answer for: nvidia-smi
    knows an NVIDIA card's memory better than the registry does."""
    have = {g.vendor for g in first}
    return tuple(first + [g for g in more if g.vendor not in have])


def detect(run: Run = _run, read: Read = _read, system: str | None = None, cards: Iterable[str] | None = None) -> Machine:
    system = (system or platform.system()).lower()
    nvidia = parse_nvidia_smi(run(["nvidia-smi", "--query-gpu=name,memory.total", "--format=csv,noheader,nounits"]) or "")
    if system == "darwin":
        memory = _gib(int((run(["sysctl", "-n", "hw.memsize"]) or "0").strip() or 0))
        if (run(["sysctl", "-n", "hw.optional.arm64"]) or "").strip() == "1":
            chip = (run(["sysctl", "-n", "machdep.cpu.brand_string"]) or "").strip() or "Apple silicon"
            return Machine("darwin", memory, (Gpu("apple", chip, memory, shared=True),))
        return Machine("darwin", memory)
    if system == "windows":
        listed = parse_windows_adapters(run(["powershell", "-NoProfile", "-NonInteractive", "-Command", _WINDOWS_ADAPTERS]) or "")
        return Machine("windows", _windows_memory_gb(), _merge(nvidia, listed))
    memory = parse_meminfo(read("/proc/meminfo") or "")
    if "microsoft" in (read("/proc/sys/kernel/osrelease") or "").lower():
        # WSL has no amdgpu sysfs; Windows itself lists the adapters, and WSL
        # can start powershell.exe.
        listed = parse_windows_adapters(run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", _WINDOWS_ADAPTERS]) or "")
        return Machine("wsl", memory, _merge(nvidia, listed))
    return Machine("linux", memory, _merge(nvidia, amd_sysfs(read, cards, run)))


def in_container() -> bool:
    return os.path.exists("/.dockerenv") or os.path.exists("/run/.containerenv")


_current: list[Machine | None] = []


def current() -> Machine | None:
    """This machine as deploy.sh found it, or as found here when the app runs
    outside a container. None when neither can say: a container started
    without deploy.sh sees only itself."""
    if not _current:
        text = os.environ.get(ENV_NAME, "").strip()
        if text:
            _current.append(Machine.from_env(text))
        elif in_container():
            _current.append(None)
        else:
            _current.append(detect())
    return _current[0]


# ---------------------------------------------------------------------------
# Which size fits

#: The share of an Apple-silicon Mac's memory the model server may take, the
#: rest being macOS, Docker's VM and the app: the large size's Q4_K_M peaked
#: at 0.56 of a 48 GB Mac running the whole stack (2026-12-09).
MAC_SHARE = 0.6
#: GPU memory the desktop and driver keep. The small size ran on an 8 GB
#: RTX 5060 (benchmarks/windows), whose nvidia-smi says 7.96 GiB.
GPU_SPARE_GB = 0.5
#: System memory for the operating system, the app and its database.
RAM_SPARE_GB = 6.0
#: A GPU with less memory than this is integrated graphics, or too small for even the small size.
MIN_GPU_GB = 4.0

GPU, PARTIAL, CPU, NO, UNKNOWN = "gpu", "partial", "cpu", "no", "unknown"


def _need(tier: dict[str, Any], name: str) -> float | None:
    value = tier.get(name)
    try:
        return float(value) if value not in (None, "") else None
    except (TypeError, ValueError):
        return None


def _offered(machine: Machine, gpu: Gpu) -> bool:
    """Whether a model service docs/local-models.md starts uses this GPU. On
    Linux that is the Compose `local` profile, which is CUDA alone; on
    Windows, and so under WSL, llama.cpp's Vulkan build takes any vendor's.
    An AMD GPU on Linux is used only by a llama-server started by hand."""
    return machine.os != "linux" or gpu.vendor == "nvidia"


def gpu_memory(machine: Machine, offered: bool = True) -> tuple[str, float]:
    """The vendor whose GPUs have the most memory, and that memory less what
    each keeps for itself. llama.cpp splits one model across GPUs of one
    backend, not across CUDA and Vulkan at once. Only the GPUs a documented
    model service uses count (`_offered`), unless `offered` is False."""
    by_vendor: dict[str, float] = {}
    for gpu in machine.gpus:
        if gpu.shared or gpu.memory_gb < MIN_GPU_GB or (offered and not _offered(machine, gpu)):
            continue
        by_vendor[gpu.vendor] = by_vendor.get(gpu.vendor, 0.0) + gpu.memory_gb - GPU_SPARE_GB
    if not by_vendor:
        return "", 0.0
    vendor = max(by_vendor, key=lambda v: by_vendor[v])
    return vendor, by_vendor[vendor]


def fit(tier: dict[str, Any], machine: Machine) -> str:
    """How a size runs here.

    gpu     - all of it on the GPU, or on an Apple-silicon Mac
    partial - a mixture of experts with some of its experts in system memory,
              where llama.cpp runs them on the CPU: the same model, slower
    cpu     - no GPU it fits on: the CPU alone
    no      - not enough memory
    unknown - its figures for this kind of machine were not measured

    The figures are the tier's in LOCAL_SETUP (config.llm.yaml): memory_gb on
    an Apple-silicon Mac; gpu_gb and ram_gb with a GPU; experts_gb, the part of
    gpu_gb that is expert weights; cpu_gb with no GPU.

    A GPU no documented model service uses, an AMD GPU on Linux, counts as
    none: there the setup page and deploy.sh offer the CPU container, and a
    size suggested for the GPU would run on the CPU.
    """
    if any(g.shared for g in machine.gpus):
        need = _need(tier, "memory_gb")
        if need is None:
            return UNKNOWN
        return GPU if need <= MAC_SHARE * machine.memory_gb else NO
    ram = machine.memory_gb - RAM_SPARE_GB
    _, vram = gpu_memory(machine)
    if vram > 0:
        gpu_gb, ram_gb, experts_gb = _need(tier, "gpu_gb"), _need(tier, "ram_gb"), _need(tier, "experts_gb")
        if gpu_gb is None or ram_gb is None:
            return UNKNOWN
        if gpu_gb <= vram and ram_gb <= ram:
            return GPU
        moved = gpu_gb - vram
        if experts_gb and moved <= experts_gb and ram_gb + moved <= ram:
            return PARTIAL
    cpu_gb = _need(tier, "cpu_gb")
    if cpu_gb is None:
        # The CPU alone needs at least the system memory it needs beside a GPU.
        ram_gb = _need(tier, "ram_gb")
        return NO if ram_gb is not None and ram_gb > ram else UNKNOWN
    return CPU if cpu_gb <= ram else NO


def recommend(tiers: list[dict[str, Any]], machine: Machine) -> dict[str, Any]:
    """Each size's fit, and the one to suggest: the largest that runs all on
    the GPU; failing that, the largest with some experts in system memory;
    failing that, the smallest that runs at all, since on the CPU alone
    speed decides. `tiers` is smallest first, as LOCAL_SETUP lists them."""
    fits = {str(t["id"]): fit(t, machine) for t in tiers if t.get("id")}
    order = list(fits)
    pick = next((i for i in reversed(order) if fits[i] == GPU), None) \
        or next((i for i in reversed(order) if fits[i] == PARTIAL), None) \
        or next((i for i in order if fits[i] == CPU), None)
    return {"fits": fits, "size": pick or ""}


def runs_on(machine: Machine) -> str:
    """Where llama.cpp would run the models: metal, cuda, vulkan (AMD and
    Intel), or cpu. A GPU a documented model service uses comes first, so
    Linux with an NVIDIA and a larger AMD GPU runs on CUDA. Linux with an AMD
    GPU alone says vulkan, for deploy.sh's line about a llama-server started
    by hand; the setup page opens the CPU container there, as `fit` does."""
    if any(g.shared and g.vendor == "apple" for g in machine.gpus):
        return "metal"
    vendor = gpu_memory(machine)[0] or gpu_memory(machine, offered=False)[0]
    return {"nvidia": "cuda", "amd": "vulkan", "intel": "vulkan"}.get(vendor, "cpu")


def describe(machine: Machine) -> str:
    """One line a person can check against what they bought: whole GB, since
    an RTX 4090 reports 24564 MiB (23.99 GiB) and Linux counts a 64 GB machine's
    memory as about 62.6 after the kernel's share."""
    gpus = [g for g in machine.gpus if not g.shared]
    shared = [g for g in machine.gpus if g.shared]
    if shared:
        return f"{shared[0].name}, {round(machine.memory_gb)} GB of memory shared with its GPU"
    parts = [f"{g.name} ({round(g.memory_gb)} GB)" for g in gpus]
    memory = f"{round(machine.memory_gb)} GB of memory" + (" in WSL" if machine.os == "wsl" else "")
    return ", ".join(parts + [memory]) if parts else f"no GPU found, {memory}"


def advice(machine: Machine, profiles: str = "") -> list[str]:
    """What deploy.sh says about the model service, given COMPOSE_PROFILES."""
    chosen = {p.strip() for p in profiles.split(",") if p.strip()}
    backend = runs_on(machine)
    lines = [f"This machine: {describe(machine)}."]
    if backend == "metal" and chosen & {"local", "local-cpu"}:
        lines.append("A container cannot use a Mac's GPU: llama-server started on the Mac itself is several times "
                     "faster than the local-cpu profile (docs/local-models.md, Mac with Apple silicon).")
    elif backend == "cuda" and "local-cpu" in chosen:
        lines.append("COMPOSE_PROFILES=local runs the local models on the NVIDIA GPU instead of the CPU.")
    elif "local" in chosen and backend != "cuda":
        lines.append("COMPOSE_PROFILES=local needs an NVIDIA GPU and the NVIDIA Container Toolkit; none was found here. "
                     "COMPOSE_PROFILES=local-cpu runs the models on the CPU.")
    elif backend == "vulkan" and "local-cpu" in chosen:
        lines.append("The Compose model service uses only NVIDIA GPUs. A Vulkan llama-server on this machine uses this one "
                     "(docs/local-models.md, Use a different model or server).")
    return lines


def main(argv: list[str]) -> int:
    if argv[:1] == ["--env"]:
        print(detect().to_env())
        return 0
    if argv[:1] == ["--describe"] and len(argv) >= 2:
        machine = Machine.from_env(argv[1])
        if machine is None:
            return 1
        print("\n".join(advice(machine, argv[2] if len(argv) > 2 else "")))
        return 0
    machine = detect()
    print(json.dumps(asdict(machine), indent=2))
    print("\n".join(advice(machine)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
