<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/mirobody-icon-dark.svg">
  <img src="docs/images/mirobody-icon.svg" alt="Mirobody" width="72">
</picture>

# Mirobody

**Mirror your body in data.**

One standard, every source, one complete picture of you — building a lasting record to understand where your health is going.<br>
Mirobody brings in all of your health data — lab reports, wearables, photos and genetic files — puts their names and units into one shared standard, and lets an AI agent answer from that record with the source behind every number.<br>
This repository is the open-source edition: run it on your own machine with one model API key, or with local models.

**English** · **[中文](README.zh-CN.md)** · **[日本語](README.ja.md)** · **[Русский](README.ru.md)**

[![PyPI](https://badgen.net/pypi/v/mirobody?label=PyPI&color=3775A9&icon=pypi)](https://pypi.org/project/mirobody/)
[![License: Apache-2.0](https://badgen.net/badge/license/Apache-2.0/blue)](LICENSE)
[![GitHub stars](https://badgen.net/github/stars/thetahealth/mirobody?icon=github&label=stars)](https://github.com/thetahealth/mirobody/stargazers)
[![Glama](https://glama.ai/mcp/servers/thetahealth/mirobody/badges/score.svg)](https://glama.ai/mcp/servers/thetahealth/mirobody)

**[▶ Live demo](https://chat.mirobody.ai/demo?ref=github-readme&lang=en)** · **[Quick start](#quick-start-docker-and-one-api-key)** · **[100% local](#run-it-100-locally)** · **[Other ways to run it](#other-ways-to-run-it)**

</div>

<p align="center">
  <img src="docs/images/ask-own-demo.gif" alt="Asking how cholesterol has changed: the agent shows each step as it works, charts three reports that name the test differently as one trend, and clicking an underlined number opens the reading and the file it came from" width="880">
</p>
<p align="center"><em>Three reports, three names for the same test. One trend, with the file behind every number.</em></p>

## Quick start: Docker and one API key

The app and your records run on your machine; a cloud model reads your documents and writes the answers (to keep the models on the machine as well, [run it 100% locally](#run-it-100-locally)). Install Docker with Compose (on Windows, in a WSL 2 terminal), then:

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
./deploy.sh
```

Or skip the clone and start from the image published on Docker Hub with every release:

```bash
mkdir mirobody && cd mirobody
docker run --rm --user "$(id -u):$(id -g)" -v "${PWD}:/out" thetahealth4mirobody/mirobody mirobody init /out
docker compose up -d
```

`init` writes `compose.yaml` and a `.env` of new keys for this install ([details and upgrades](docs/quickstart.md#docker-only)). Where Docker Hub cannot be reached, use `./deploy.sh`: it falls back to a mirror.

1. **Paste one key.** Open the setup link `deploy.sh` or `init` prints and enter a key from [OpenRouter](https://openrouter.ai/keys), [OpenAI](https://platform.openai.com/api-keys), [Gemini](https://aistudio.google.com/apikey), [Anthropic](https://platform.claude.com/settings/keys), DeepSeek, DashScope, or any OpenAI-compatible gateway whose model reads images. It is saved only after a real request through it succeeds. To skip the page: `OPENROUTER_API_KEY=sk-or-... ./deploy.sh`.
2. **Sign in and ask.** Open `http://localhost:18060`, sign in as `you@mirobody.ai` with code `111111` on the Email code tab, and ask **"How has my cholesterol changed?"** The demo holds **2,022 readings**: yours, and `mom@mirobody.ai`'s, shared with you view-only.
3. **Add a report.** Upload a synthetic sample from [`demo/upload/`](demo/) on the Data page and watch it join the trend. Before real records, apply the [server settings](https://docs.mirobody.ai/en/deployment/production).

`docker compose exec mirobody mirobody doctor` names the model each part of the app uses, and `--probe` sends each a real request. A key written into `.env` by hand takes `docker compose up -d`, not `restart`. → [Self-host guide](https://docs.mirobody.ai/en/self-host) · [Walkthrough](docs/walkthrough.md) · [Which model to choose](docs/model-choice.md)

## Run it 100% locally

**The app, your records and the models all run on your own machine, with no model API key.** Docker with Compose starts the app and [llama.cpp](https://github.com/ggml-org/llama.cpp) with two models: one answers your questions, one reads your documents.

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
COMPOSE_PROFILES=local-cpu ./deploy.sh
```

Allow 16 GB of memory, at least 8 GB of it for Docker. No GPU is needed; on Windows, run the commands in a WSL 2 terminal. The first start downloads the container images and the model weights. After that, reading documents, standardizing them and answering all happen on the machine; on a CPU an answer can take minutes. Open the link the script prints, sign in with the demo account from the quick start, and ask.

The script starts the small size. The setup page offers all three and marks the one that suits the machine:

| Size | Answering model | Download, with GLM-OCR | Runs on |
| --- | --- | --- | --- |
| **Small**, the default | MiniCPM5-2B | About 4.1 GB | 16 GB of memory, no GPU |
| **Medium** | MiniCPM5-15B-A2.5B | About 10.6 GB | A 24 GB Mac, or an NVIDIA GPU with 16 GB |
| **Large** | Qwen4-35B-A3B | About 31.0 GB | A 48 GB Mac, or an NVIDIA GPU with 24 GB and 32 GB of memory |

All three read documents with GLM-OCR. With an NVIDIA GPU, use `COMPOSE_PROFILES=local ./deploy.sh`. On an Apple-silicon Mac, run llama.cpp on the host, because a Docker container cannot use the Mac's GPU: [Mac, NVIDIA and Windows setups](docs/local-models.md#choose-your-setup).

<p align="center">
  <img src="docs/images/setup-demo.gif" alt="The first-run page: a model name edited beside an OpenRouter key, then 100% on this machine: on a 48 GB Mac the page suggests the large size, Qwen4-35B-A3B, finds the llama.cpp server, loads both models and is ready" width="880">
</p>

→ [Run models locally](https://docs.mirobody.ai/en/local-models) · [Which model to choose](docs/model-choice.md) · [Measurements](benchmarks/local_models/README.md)

## Other ways to run it

- **No Docker:** `scripts/install_native.sh` on Debian 13 or Ubuntu 24.04/26.04 ([steps](docs/quickstart.md#without-docker)).
- **In the browser:** the same app in [GitHub Codespaces](https://codespaces.new/thetahealth/mirobody?quickstart=1), with the same key ([steps](https://docs.mirobody.ai/en/quickstart#try-it-in-codespaces)).
- **Only the engine:** [one command](#try-the-engine-with-one-command), no model and no key.
- **Nothing to run:** your own records in [Theta Web](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme) or the [Theta mobile app](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme). For an organization, see [Mirobody and Theta](#mirobody-and-theta).

## What you can do

- **Compare reports across labs.** PDFs, phone photos and spreadsheets, 23 file types in all, land in one history; every reading links to the page it came from.
- **Bring in everyday data.** Import an Apple Health export, or connect Garmin, Oura and Whoop.
- **Look after your family.** Each member chooses who sees their record; you can keep one for a parent who never signs in ([how it works](#look-after-your-family)).
- **Write a health journal.** `headache since last night, BP 150/95, no fever` becomes one coded complaint and two coded readings; "no fever" is not logged as a fever.
- **Explore genetic data.** Upload a 23andMe, AncestryDNA or WeGene export, or a VCF, and ask by rsID, gene or region; drug questions get [CPIC](https://cpicpgx.org/) guideline coverage, never a change of medication.
- **Use your own agent.** Connect Claude Code, Codex or Cursor over MCP, or embed the offline engine in Python.

Mirobody does not diagnose or prescribe, and its answers are not medical advice.

## Look after your family

<p align="center">
  <picture>
    <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="docs/images/care-circle-sharing-mobile-dark.svg">
    <source media="(max-width: 640px)" srcset="docs/images/care-circle-sharing-mobile.svg">
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/care-circle-sharing-dark.svg">
    <img src="docs/images/care-circle-sharing.svg" alt="Invite a family member; they choose whether you may view or edit their own record; ask about the record they share. A family member who does not sign in can be managed by you until they take over and choose your access" width="920">
  </picture>
</p>

Joining a care circle shares nothing by itself. Each member decides whether the others may view or edit their own record, and nobody else can make that choice for them. A parent who never signs in can have a record that you keep; when they want their own login, they claim it and choose what you keep: edit, view or nothing. In the demo, `mom@mirobody.ai` shares a record with you view-only, so you can ask about it and cannot change it.

→ [See it in the walkthrough](docs/walkthrough.md) · [The sharing rules as a table you can print](examples/06_care_circle_rules.py)

## Collect · Standardize · Agent

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/collect-standardize-agent-dark.svg">
  <img src="docs/images/collect-standardize-agent.svg" alt="Collect reports, device data and genetics; standardize names and units so sources compare; ask across your history and trace each answer to its source" width="920">
</picture>
</p>

| Stage | What it does | Where |
| --- | --- | --- |
| **① Collect** | Lab reports, devices, photos, genetic files and journal entries come in from every source; each reading keeps the file it came from. | [`collect/`](mirobody/collect/) |
| **② Standardize** | `A1c`, `HbA1c` and `Glycated Hemoglobin` resolve to one code, units to one standard, offline: readings from scattered sources land as clean rows in one table. A name it cannot place stays unresolved. | [`standardize/`](mirobody/standardize/) |
| **③ Agent** | Answers come from tools that query that table, not from the model's memory: trends, comparisons across labs and devices, a chart. Every number traces to its file, so you can check it instead of taking it on trust. | [`agent/`](mirobody/agent/) |

A 2019 checkup prints *Hemoglobin 13.5 g/dL*, a 2024 report from another hospital *血红蛋白 135 g/L*: two tests and a tenfold jump, to the eye, but one test with one value. Three public code systems say so, and the codes come from vocabularies bundled with the package ([`kernel/`](mirobody/kernel/), the library all three stages share), never from the model:

- **[LOINC](https://loinc.org/)** codes lab tests: `Hemoglobin`, `HGB`, `血红蛋白` and `ヘモグロビン` are all `718-7`.
- **[UCUM](https://ucum.org/)** codes units and converts between them: `13.5 g/dL` and `135 g/L` are the same amount.
- **[ICPC-3](https://icpc-3.info/)** codes symptoms: a journal's `headache` becomes `NS01`.

→ [Medical codes in plain words](https://docs.mirobody.ai/en/concepts/standards) · [How a reading is standardized](docs/site/standardization.md) · [The pipeline](docs/pipeline.md)

## Try the engine with one command

No clone, Docker, model or key. With [uv](https://docs.astral.sh/uv/getting-started/installation/) installed:

```bash
uvx --python 3.12 mirobody resolve "LDL cholesterol" 血红蛋白 ヘモグロビン "Total Kolesterol" 血脂
```

`血红蛋白` and `ヘモグロビン` both resolve to `718-7`. `血脂` (blood lipids) stays unresolved: it names a category, not one test. The first run downloads the package; after that the resolver works offline.

<p align="center"><img src="docs/images/resolve-demo.gif" alt="mirobody resolve: Chinese and Japanese names for haemoglobin resolve to the same LOINC code, while a broad category stays unresolved" width="880"></p>

Give the same engine to your AI agent, still without a key. In Claude Code (`claude.cmd` in Windows PowerShell; [other MCP clients](https://docs.mirobody.ai/en/tools/mcp-integration#local-terminology-over-stdio)):

```bash
claude mcp add mirobody -- uvx --python 3.12 mirobody mcp
```

## Build on Mirobody

| You want | Start here |
| --- | --- |
| Your record in Claude Code, Codex, Cursor or Gemini CLI | In the running app, **Settings → MCP link** (valid for 10 days by default), then [one line per client](https://docs.mirobody.ai/en/tools/mcp-integration) |
| The offline engine as tools in any MCP client, with no app | `uvx --python 3.12 mirobody mcp` over stdio ([client setup](https://docs.mirobody.ai/en/tools/mcp-integration#local-terminology-over-stdio)) |
| Mirobody inside DeepSeek Harness | [dsh-plugin-mirobody](https://github.com/zwbao/dsh-plugin-mirobody), a community plugin by zwbao |
| Names and units resolved in your own code | `pip install mirobody`: offline, no key, numpy the only dependency ([library guide](docs/quickstart.md#a--the-library)) |
| Your coding agent taught the workflow | `npx skills add thetahealth/mirobody --skill standardize-health-data` ([skills](skills/README.md)) |
| A new device provider or tool | Drop a file into `mirobody/collect/providers/` or `mirobody/agent/tools/` ([CONTRIBUTING](CONTRIBUTING.md)) |

Every MCP tool the app serves is scoped to the signed-in person. The stdio server is in the official MCP Registry as `ai.thetahealth/mirobody`; directories copy it on their own schedule, so take the install line from here.

```python
from mirobody import resolve, resolve_reading

resolve("血红蛋白").loinc                                     # '718-7'   any language, one code
resolve_reading("total cholesterol", "5.0", "mmol/L").loinc  # '14647-2' the unit picks the code...
resolve_reading("total cholesterol", "193", "mg/dL").loinc   # '2093-3'  ...mass, not moles
resolve("中性粒细胞百分比").loinc                               # '26511-6' Neutrophils/Leukocytes
resolve("血脂").resolved                                     # False    a category, not one test
```

### Numbers you can check

| Claim | Check it |
| --- | --- |
| **803/803** on the tests an ordinary checkup prints, in English, Chinese, Japanese, Russian, Estonian and Turkish | [`test_engine_coverage.py`](mirobody/tests/test_engine_coverage.py) prints the score |
| **65,841 LOINC 2.83 codes** and **1,059,621 names** pointing at them: LOINC's own 21 languages, plus report spellings added one reviewed row at a time | [`fhir_loinc_bundle.NOTICE`](mirobody/res/loinc/fhir_loinc_bundle.NOTICE) · [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) |
| **345 UCUM units** with dimensional analysis, and **902 catalogue members for device and laboratory indicators** | [Standardization](docs/standardization.md) · [Device crosswalk](docs/device-crosswalk.md) |
| 23andMe, AncestryDNA, WeGene, MyHeritage and FamilyTreeDNA exports and VCF (GRCh37 or GRCh38) give **the same 13 calls across 12 genes** on packaged public 1000 Genomes samples | [`test_packaged_examples.py`](benchmarks/genomics/test_packaged_examples.py) · [Public genotype examples](mirobody/testing/genomics/README.md) |
| The package names its vocabulary: `mirobody.BUNDLE_VERSION` is `loinc-2.83+2026.12.15-ec3372e434ed` | `python -c "import mirobody; print(mirobody.BUNDLE_VERSION)"` |
| Public health-agent benchmarks: [ESL-Bench](https://huggingface.co/datasets/mirobody/ESL-Bench), [MedHall-Bench](https://huggingface.co/datasets/mirobody/MedHall-Bench), [MedHarm-Bench](https://huggingface.co/datasets/mirobody/MedHarm-Bench) | [`mirobody-eval`](https://github.com/thetahealth/mirobody-eval) · [`benchmarks/`](benchmarks/README.md) |

## What stays on your machine

The app, your records and every name-to-code step always do, except in Codespaces, where they live in your codespace on GitHub's cloud; with a cloud key, the documents and questions a model must read go to that vendor under its terms, and with local models they stay too. A device vendor sees data only once you link it, and Mirobody reports no usage anywhere. → [What leaves the machine](https://docs.mirobody.ai/en/self-host#what-leaves-the-machine) · [Every address the server can call](SECURITY.md)

## Mirobody and Theta

Standardize enough of your data, for long enough, and something new appears: a complete, continuous account of one human body. We call it your Mirobody. It can live in three places:

- **On your own machine, with this repository.** Free under Apache 2.0: you run it, and you hold the records.
- **In [Theta](https://www.thetahealth.ai/), which keeps it for you.** Theta is Theta Health's personal health app, on the [web](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme_theta) and on [mobile](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme_theta); Mirobody is the health data engine behind it.
- **At your organization.** Theta Health deploys Theta privately in your own cloud or data center, or offers its standardization as an API, both with Theta's in-house indicator system. Write to [support@thetahealth.ai](mailto:support@thetahealth.ai?subject=Theta%20for%20organizations).

**One engine, two standards.** The open-source edition and Theta differ at one step, Standardize. Both code a reading against a curated list; what differs is the list and what does the matching:

- **Open-source edition · public standards.** LOINC for lab tests, ICPC-3 for symptoms, UCUM for units. Rules match offline and give the same answer every time; anyone can look a code up.
- **Theta · proprietary standard.** 1,000+ indicators curated by our medical team, covering 600,000+ names seen in real-world data, each with its unit, reference ranges and conversion rules. A model matches each name to one of them; doctors review the matches and the user confirms. Advanced indicators such as Body Age and Fracture Risk are built on it, as internal, closed-source Mirobody capabilities, and are not in this edition.

→ [The three side by side](https://docs.mirobody.ai/en#mirobody-and-theta)

## Contributing

The most useful contribution is a term the resolver gets wrong. If `mirobody resolve "<term>"` answers wrong or not at all, [report it](https://github.com/thetahealth/mirobody/issues/new?template=wrong-term.yml), or send one row of [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) with a test case: that is how Russian, Estonian ([#88](https://github.com/thetahealth/mirobody/pull/88)) and Turkish ([#140](https://github.com/thetahealth/mirobody/pull/140)) arrived. [CONTRIBUTING.md](CONTRIBUTING.md) has the setup and the checks. The recordings and diagrams in [`docs/images`](./docs/images/README.md) are Apache-2.0, free to use in a post.

Built on [HL7 FHIR](https://hl7.org/fhir/), [LOINC](https://loinc.org/) from the [Regenstrief Institute](https://www.regenstrief.org/), [UCUM](https://ucum.org/), [ICPC-3](https://icpc-3.info/) (WONCA), [CPIC](https://cpicpgx.org/), [llama.cpp](https://github.com/ggml-org/llama.cpp), [deepagents](https://github.com/langchain-ai/deepagents), and the local models [MiniCPM](https://github.com/OpenBMB/MiniCPM) (OpenBMB), [GLM-OCR](https://huggingface.co/zai-org/GLM-OCR) (Z.ai) and [Qwen](https://huggingface.co/Qwen/Qwen4-35B-A3B), with thanks. Terminology licences: [`LICENSE-3RD-PARTY`](LICENSE-3RD-PARTY).

<div align="center">

**If Mirobody helped you make sense of a report, a star helps the next person find it.**

<a href="https://www.star-history.com/#thetahealth/mirobody&Date">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://api.star-history.com/svg?repos=thetahealth/mirobody&type=Date&theme=dark" />
    <source media="(prefers-color-scheme: light)" srcset="https://api.star-history.com/svg?repos=thetahealth/mirobody&type=Date" />
    <img alt="Star History Chart" src="https://api.star-history.com/svg?repos=thetahealth/mirobody&type=Date" />
  </picture>
</a>

[Documentation](docs/README.md) · [Discussions](https://github.com/thetahealth/mirobody/discussions) · [Roadmap](docs/roadmap.md) · [Changelog](CHANGELOG.md) · [Security](SECURITY.md) · [AGENTS.md](AGENTS.md)

Apache 2.0 · © 2026 [Theta Health](https://thetahealth.ai)

</div>

<!-- mcp-name: ai.thetahealth/mirobody -->
