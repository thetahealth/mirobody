"""The deployment presets agree on weights, context and the canonical template."""

import configparser
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[2]


def _preset(name):
    preset = configparser.ConfigParser(interpolation=None)
    # llama.cpp puts its format version before the first model section.
    source = (ROOT / "docker" / name).read_text(encoding="utf-8")
    preset.read_string("[header]\n" + source)
    assert preset["header"]["version"] == "1"
    return preset


@pytest.mark.parametrize("name", ["local-models.ini", "local-models-cpu.ini"])
def test_small_weights_and_template_agree(name):
    small = _preset(name)["minicpm5-2b"]
    assert small["hf-repo"] == "openbmb/MiniCPM5-2B-GGUF:Q8_0"
    assert small["chat-template-file"] == "docker/minicpm5-2b.jinja"
    assert (ROOT / small["chat-template-file"]).is_file()


@pytest.mark.parametrize("name", ["local-models.ini", "local-models-cpu.ini"])
def test_medium_weights_and_template_agree(name):
    medium = _preset(name)["minicpm5-15b-a2.5b"]
    assert medium["hf-repo"] == "openbmb/MiniCPM5-15B-A2.5B-GGUF:Q4_K_M"
    # Its GGUF carries the 2B's template, list-argument fault included.
    assert medium["chat-template-file"] == "docker/minicpm5-2b.jinja"


@pytest.mark.parametrize("name", ["local-models.ini", "local-models-cpu.ini"])
def test_large_weights_agree(name):
    large = _preset(name)["qwen4-35b-a3b"]
    # The tag brings the vision projector; the GGUF's own template passes
    # template_check, so there is no file to fix it.
    assert large["hf-repo"] == "unsloth/Qwen4-35B-A3B-GGUF:UD-IQ3_XXS"
    assert "chat-template-file" not in large


@pytest.mark.parametrize("name", ["local-models.ini", "local-models-cpu.ini"])
def test_the_large_size_caps_thinking_but_never_sets_its_effort(name):
    large = _preset(name)["qwen4-35b-a3b"]
    assert large["reasoning-budget"] == "2048"
    # Qwen4's template answers an effort sent with thinking off with HTTP 500,
    # and every local-utils request has thinking off: the app sends the effort
    # on thinking turns only (config.llm.yaml, `local`).
    assert "reasoning-effort" not in large


def test_only_the_gpu_preset_drafts_with_the_large_size_mtp_head():
    # The draft was measured on a GPU (Metal) only; the CPU preset leaves it off.
    assert _preset("local-models.ini")["qwen4-35b-a3b"]["spec-type"] == "draft-mtp"
    assert "spec-type" not in _preset("local-models-cpu.ini")["qwen4-35b-a3b"]


@pytest.mark.parametrize("name", ["local-models.ini", "local-models-cpu.ini"])
def test_every_setup_size_is_a_preset_section(name):
    # The setup page loads a size by asking the router for these ids; one the
    # preset lacks fails only when someone picks it. CI also runs this file
    # with numpy and pytest alone, where there is no YAML reader.
    yaml = pytest.importorskip("yaml")
    tiers = yaml.safe_load((ROOT / "config.llm.yaml").read_text(encoding="utf-8"))["LOCAL_SETUP"]["tiers"]
    preset = _preset(name)
    assert [t["id"] for t in tiers] == ["small", "medium", "large"]
    for tier in tiers:
        assert tier["agent"] in preset, tier["id"]
        assert tier["ocr"] in preset, tier["id"]


def test_cpu_context_retains_unquantized_kv_cache():
    preset = _preset("local-models-cpu.ini")
    small = preset["minicpm5-2b"]
    effective = dict(preset["*"]) | dict(small)
    assert small["c"] == "32768"
    assert effective.get("cache-type-k", "f16") == "f16"
    assert effective.get("cache-type-v", "f16") == "f16"


@pytest.mark.parametrize("section", ["minicpm5-2b", "minicpm5-15b-a2.5b", "qwen4-35b-a3b"])
def test_gpu_context_uses_q8_kv_cache(section):
    model = _preset("local-models.ini")[section]
    assert model["c"] == "65536"
    assert model["cache-type-k"] == "q8_0"
    assert model["cache-type-v"] == "q8_0"
    assert model["flash-attn"] == "on"
