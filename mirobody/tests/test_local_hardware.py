"""The machine the local models run on (kernel/infra/config/hardware.py), as each
platform's own tools describe it, and which size fits it."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from mirobody.kernel.infra.config import hardware
from mirobody.kernel.infra.config.hardware import Gpu, Machine

ROOT = Path(__file__).resolve().parents[2]

# What each tool printed (formats from the tools' documentation and, for
# nvidia-smi and sysctl, from the machines the sizes were measured on).
NVIDIA_SMI = "NVIDIA GeForce RTX 4090, 24564\n"
NVIDIA_SMI_TWO = "NVIDIA RTX A6000, 49140\nNVIDIA GeForce RTX 3090, 24576\nNVIDIA Jetson, [N/A]\n"
LSPCI_7900 = ("03:00.0 VGA compatible controller: Advanced Micro Devices, Inc. [AMD/ATI] Navi 31 "
              "[Radeon RX 7900 XT/7900 XTX/7900M] (rev c8)\n")
WINDOWS = json.dumps([
    {"name": "AMD Radeon RX 7900 XTX", "vendor": "Advanced Micro Devices, Inc.", "bytes": 25753026560, "bytes32": None},
    {"name": "Intel(R) UHD Graphics 770", "vendor": "Intel Corporation", "bytes": None, "bytes32": 134217728},
    {"name": "Microsoft Basic Display Adapter", "vendor": "Microsoft", "bytes": None, "bytes32": None},
])

TIERS = [
    {"id": "small", "agent": "minicpm5-2b", "memory_gb": 8.2, "gpu_gb": 7.0, "ram_gb": 2.0, "cpu_gb": 6.0},
    {"id": "medium", "agent": "minicpm5-15b-a2.5b", "memory_gb": 12.3, "gpu_gb": 13.0, "ram_gb": 2.0,
     "experts_gb": 7.6, "cpu_gb": 15.7},
    {"id": "large", "agent": "qwen4-35b-a3b", "memory_gb": 26.8, "gpu_gb": 25.5, "ram_gb": 12.0,
     "experts_gb": 16.9},
]


def runner(answers: dict[str, str]):
    def run(cmd: list[str]) -> str | None:
        return next((out for key, out in answers.items() if " ".join(cmd).startswith(key)), None)
    return run


def reader(files: dict[str, str]):
    return lambda path: files.get(path)


def test_nvidia_smi_lines_become_gpus_in_gib():
    assert hardware.parse_nvidia_smi(NVIDIA_SMI) == [Gpu("nvidia", "NVIDIA GeForce RTX 4090", 24.0)]
    two = hardware.parse_nvidia_smi(NVIDIA_SMI_TWO)
    assert [g.name for g in two] == ["NVIDIA RTX A6000", "NVIDIA GeForce RTX 3090"]  # [N/A] left out


def test_linux_with_an_nvidia_gpu():
    machine = hardware.detect(
        run=runner({"nvidia-smi": NVIDIA_SMI}),
        read=reader({"/proc/meminfo": "MemTotal:       65595960 kB\n", "/proc/sys/kernel/osrelease": "6.8.0-49-generic\n"}),
        system="Linux", cards=[])
    assert machine == Machine("linux", 62.6, (Gpu("nvidia", "NVIDIA GeForce RTX 4090", 24.0),))
    assert hardware.runs_on(machine) == "cuda"


def test_linux_amd_from_sysfs_without_rocm():
    files = {
        "/proc/meminfo": "MemTotal:       32768000 kB\n",
        "/sys/class/drm/card1/device/vendor": "0x1002\n",
        "/sys/class/drm/card1/device/mem_info_vram_total": "25753026560\n",
        "/sys/class/drm/card0/device/vendor": "0x8086\n",  # the CPU's own graphics
    }
    machine = hardware.detect(run=runner({"lspci": LSPCI_7900}), read=reader(files), system="Linux",
                              cards=["/sys/class/drm/card0", "/sys/class/drm/card1", "/sys/class/drm/card1-DP-1"])
    assert machine.gpus == (Gpu("amd", "Navi 31 [Radeon RX 7900 XT/7900 XTX/7900M]", 24.0),)
    assert hardware.runs_on(machine) == "vulkan"


def test_wsl_asks_windows_for_an_amd_card():
    machine = hardware.detect(
        run=runner({"powershell.exe": WINDOWS}),
        read=reader({"/proc/meminfo": "MemTotal:       16303340 kB\n",
                     "/proc/sys/kernel/osrelease": "5.15.167.4-microsoft-standard-WSL2\n"}),
        system="Linux")
    assert machine.os == "wsl"
    assert [g.vendor for g in machine.gpus] == ["amd", "intel"]
    assert machine.gpus[0].memory_gb == 24.0
    assert "in WSL" in hardware.describe(machine)


def test_windows_registry_size_as_bytes():
    little_endian_8_gib = list((8 * 1024**3).to_bytes(8, "little"))
    gpus = hardware.parse_windows_adapters(json.dumps({"name": "AMD Radeon RX 7600", "vendor": "Advanced Micro Devices, Inc.",
                                                       "bytes": little_endian_8_gib}))
    assert gpus == [Gpu("amd", "AMD Radeon RX 7600", 8.0)]


def test_nvidia_smi_answers_for_nvidia_over_the_registry():
    listed = hardware.parse_windows_adapters(json.dumps({"name": "NVIDIA GeForce RTX 4090", "vendor": "NVIDIA",
                                                         "bytes": 4 * 1024**3}))
    merged = hardware._merge(hardware.parse_nvidia_smi(NVIDIA_SMI), listed)
    assert merged == (Gpu("nvidia", "NVIDIA GeForce RTX 4090", 24.0),)


def test_apple_silicon_shares_its_memory():
    machine = hardware.detect(
        run=runner({"sysctl -n hw.memsize": "51539607552\n", "sysctl -n hw.optional.arm64": "1\n",
                    "sysctl -n machdep.cpu.brand_string": "Apple M4 Pro\n"}),
        system="Darwin")
    assert machine == Machine("darwin", 48.0, (Gpu("apple", "Apple M4 Pro", 48.0, shared=True),))
    assert hardware.runs_on(machine) == "metal"


def test_the_env_value_round_trips_and_a_broken_one_says_nothing():
    machine = Machine("linux", 62.6, (Gpu("nvidia", "NVIDIA GeForce RTX 4090", 24.0),))
    assert Machine.from_env(machine.to_env()) == machine
    assert "\n" not in machine.to_env()  # one .env line
    assert Machine.from_env("not json") is None
    assert Machine.from_env('{"gpus": []}') is None


@pytest.mark.parametrize(("memory", "sizes"), [
    (16, {"small": "gpu", "medium": "no", "large": "no"}),
    (24, {"small": "gpu", "medium": "gpu", "large": "no"}),
    (36, {"small": "gpu", "medium": "gpu", "large": "no"}),
    (48, {"small": "gpu", "medium": "gpu", "large": "gpu"}),
])
def test_a_mac_fits_what_its_shared_memory_holds(memory, sizes):
    mac = Machine("darwin", memory, (Gpu("apple", "Apple M4", memory, shared=True),))
    assert hardware.recommend(TIERS, mac)["fits"] == sizes


def test_a_24_gb_gpu_holds_medium_and_large_only_with_some_experts_in_memory():
    machine = Machine("linux", 64, (Gpu("nvidia", "NVIDIA GeForce RTX 4090", 24.0),))
    assert hardware.recommend(TIERS, machine) == {"fits": {"small": "gpu", "medium": "gpu", "large": "partial"},
                                                  "size": "medium"}


def test_too_little_system_memory_keeps_experts_off_the_cpu():
    machine = Machine("linux", 16, (Gpu("nvidia", "NVIDIA GeForce RTX 4090", 24.0),))
    assert hardware.recommend(TIERS, machine)["fits"]["large"] == "no"


def test_an_8_gb_gpu_suggests_small_on_the_gpu_over_medium_mostly_on_the_cpu():
    machine = Machine("linux", 32, (Gpu("nvidia", "NVIDIA GeForce RTX 5060", 8.0),))
    assert hardware.recommend(TIERS, machine) == {"fits": {"small": "gpu", "medium": "partial", "large": "unknown"},
                                                  "size": "small"}


def test_two_gpus_of_one_vendor_add_up():
    machine = Machine("linux", 128, (Gpu("nvidia", "A", 16.0), Gpu("nvidia", "B", 16.0)))
    assert hardware.recommend(TIERS, machine)["size"] == "large"


def test_without_a_gpu_the_smallest_that_runs():
    machine = Machine("linux", 64)
    result = hardware.recommend(TIERS, machine)
    assert result == {"fits": {"small": "cpu", "medium": "cpu", "large": "unknown"}, "size": "small"}


def test_integrated_graphics_is_no_gpu():
    machine = Machine("windows", 16, (Gpu("intel", "Intel(R) UHD Graphics 770", 0.1),))
    assert hardware.runs_on(machine) == "cpu"
    assert hardware.recommend(TIERS, machine)["fits"]["small"] == "cpu"


def test_an_amd_gpu_on_linux_fits_the_sizes_to_the_cpu_container():
    """No documented model service uses it there: the setup page opens the
    CPU container, so a size suggested for the GPU would run on the CPU."""
    machine = Machine("linux", 64, (Gpu("amd", "Radeon RX 7900 XTX", 24.0),))
    assert hardware.recommend(TIERS, machine) == hardware.recommend(TIERS, Machine("linux", 64))
    assert hardware.runs_on(machine) == "vulkan"  # deploy.sh still names the hand-started route


def test_linux_runs_on_its_nvidia_gpu_beside_a_larger_amd_one():
    machine = Machine("linux", 32, (Gpu("nvidia", "NVIDIA GeForce RTX 5060", 8.0),
                                    Gpu("amd", "Radeon RX 7900 XTX", 24.0)))
    assert hardware.runs_on(machine) == "cuda"
    assert hardware.recommend(TIERS, machine) == hardware.recommend(TIERS, Machine("linux", 32, machine.gpus[:1]))


@pytest.mark.parametrize("os_name", ["windows", "wsl"])
def test_an_amd_gpu_counts_where_the_vulkan_build_runs(os_name):
    amd = Machine(os_name, 64, (Gpu("amd", "AMD Radeon RX 7900 XTX", 24.0),))
    nvidia = Machine(os_name, 64, (Gpu("nvidia", "NVIDIA GeForce RTX 4090", 24.0),))
    assert hardware.runs_on(amd) == "vulkan"
    assert hardware.recommend(TIERS, amd) == hardware.recommend(TIERS, nvidia)


def test_an_unmeasured_figure_is_unknown_not_a_guess():
    machine = Machine("linux", 64, (Gpu("nvidia", "NVIDIA GeForce RTX 4090", 24.0),))
    assert hardware.fit({"id": "x", "agent": "y", "memory_gb": 8.0}, machine) == "unknown"


@pytest.mark.parametrize(("machine", "profiles", "says"), [
    (Machine("darwin", 48, (Gpu("apple", "Apple M4 Pro", 48, shared=True),)), "local-cpu", "llama-server started on the Mac"),
    (Machine("linux", 64, (Gpu("nvidia", "NVIDIA GeForce RTX 4090", 24.0),)), "local-cpu", "COMPOSE_PROFILES=local runs"),
    (Machine("linux", 64), "local", "needs an NVIDIA GPU"),
    (Machine("linux", 64, (Gpu("amd", "Radeon RX 7900 XTX", 24.0),)), "local-cpu", "Vulkan llama-server"),
])
def test_deploy_advice_follows_the_profile(machine, profiles, says):
    lines = hardware.advice(machine, profiles)
    assert lines[0].startswith("This machine: ")
    assert says in lines[1]


def test_no_advice_beyond_the_machine_when_the_profile_suits_it():
    machine = Machine("linux", 64, (Gpu("nvidia", "NVIDIA GeForce RTX 4090", 24.0),))
    assert len(hardware.advice(machine, "local")) == 1
    assert len(hardware.advice(machine, "")) == 1


def test_the_file_runs_alone_on_the_hosts_python():
    """deploy.sh runs it with `python3 -I` and none of the app's packages:
    importing anything outside the standard library would end in an
    ImportError on the host and no LOCAL_HARDWARE."""
    path = ROOT / "mirobody" / "kernel" / "infra" / "config" / "hardware.py"
    machine = Machine("linux", 64, (Gpu("nvidia", "NVIDIA GeForce RTX 4090", 24.0),))
    done = subprocess.run([sys.executable, "-I", "-X", "utf8", str(path), "--describe", machine.to_env(), "local-cpu"],
                          capture_output=True, encoding="utf-8", check=True, timeout=60)
    assert "NVIDIA GeForce RTX 4090 (24 GB)" in done.stdout


def test_the_config_gives_every_size_its_figures():
    yaml = pytest.importorskip("yaml")

    tiers = yaml.safe_load((ROOT / "config.llm.yaml").read_text(encoding="utf-8"))["LOCAL_SETUP"]["tiers"]
    for tier in tiers:
        for name in ("memory_gb", "gpu_gb", "ram_gb"):
            assert isinstance(tier.get(name), (int, float)), (tier["id"], name)
    moe = {t["id"]: t.get("experts_gb") for t in tiers}
    assert moe["small"] is None and moe["medium"] and moe["large"]


def _setup_router(monkeypatch, machine: Machine | None):
    pytest.importorskip("fastapi")
    import importlib

    # The package re-exports the router under the module's own name.
    setup_router = importlib.import_module("mirobody.server.routers.setup_router")

    monkeypatch.setattr(hardware, "_current", [machine])
    monkeypatch.setattr(setup_router, "_local_setup", lambda: {"tiers": TIERS})
    return setup_router


def test_the_setup_page_hears_the_machine_and_the_size_to_suggest(monkeypatch):
    setup = _setup_router(monkeypatch, Machine("linux", 64, (Gpu("nvidia", "NVIDIA GeForce RTX 4090", 24.0),)))
    assert setup._machine() == {
        "describe": "NVIDIA GeForce RTX 4090 (24 GB), 64 GB of memory",
        "runs_on": "cuda",
        "memory_gb": 64,
        "os": "linux",
        "gpus": [{"vendor": "nvidia", "name": "NVIDIA GeForce RTX 4090", "memory_gb": 24.0, "shared": False}],
        "fits": {"small": "gpu", "medium": "gpu", "large": "partial"},
        "recommended": "medium",
    }


def test_a_container_that_cannot_tell_suggests_nothing(monkeypatch):
    setup = _setup_router(monkeypatch, None)
    assert setup._machine() is None


def test_the_machine_is_told_only_to_whoever_holds_the_setup_token(monkeypatch):
    # After the helper's importorskip: a [parse] install has no FastAPI.
    setup = _setup_router(monkeypatch, Machine("linux", 64, (Gpu("nvidia", "NVIDIA GeForce RTX 4090", 24.0),)))
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    monkeypatch.setattr(setup, "_token", "right-token")
    monkeypatch.setattr(setup, "_failures", {})
    monkeypatch.delenv("LOCAL_BASE_URL", raising=False)
    app = FastAPI()
    app.include_router(setup.router)
    client = TestClient(app)
    anyone = client.get("/api/setup").json()["data"]["local"]
    assert anyone["machine"] is None
    trusted = client.get("/api/setup", headers={"X-Setup-Token": "right-token"}).json()["data"]["local"]
    assert trusted["machine"]["recommended"] == "medium"


def test_the_machine_is_described_in_whole_gb():
    # nvidia-smi's 24564 MiB and a 64 GB machine's MemTotal, as Linux reports them.
    machine = Machine("linux", 62.6, (Gpu("nvidia", "NVIDIA GeForce RTX 4090", 23.99),))
    assert hardware.describe(machine) == "NVIDIA GeForce RTX 4090 (24 GB), 63 GB of memory"
