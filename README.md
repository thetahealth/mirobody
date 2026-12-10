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

**[▶ Live demo](https://chat.mirobody.ai/demo?ref=github-readme&lang=en)** · **[Quick start](#quick-start-docker-and-one-api-key)** · **[100% local](#run-everything-100-locally)** · **[Theta app](#mirobody-and-theta)** · **[For organizations](#for-organizations)**

</div>

<p align="center">
  <img src="docs/images/ask-own-demo.gif" alt="Asking how cholesterol has changed: the agent shows each step as it works, charts three reports that name the test differently as one trend, and clicking an underlined number opens the reading and the file it came from" width="880">
</p>
<p align="center"><em>Three reports, three names for the same test. One trend, with the file behind every number.</em></p>

## Choose where to start

| You want to | Start here | What you need |
| --- | --- | --- |
| **Run the full app on your machine, with a cloud model** (where most people start) | **[Docker + one API key](#quick-start-docker-and-one-api-key)** | Docker with Compose; one model API key |
| Try the full app in your browser, with nothing installed | [GitHub Codespaces](#try-the-full-app-in-codespaces) | A GitHub account; one model API key |
| Keep the models on your machine too | [100% local with Docker](#run-everything-100-locally) | Docker with Compose; 16 GB memory; no API key |
| Run on a server without Docker | [No Docker](#run-without-docker) | Debian 13, Ubuntu 24.04 or 26.04; the distribution's PostgreSQL; Python 3.12; one model API key |
| Standardize names and units only, in a terminal or inside your AI agent | [One command](#try-the-engine-with-one-command) | uv; no model or API key |
| Use it on your own records with nothing to run | Try Mirobody in [Theta Web](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme), or in the [Theta mobile app](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme) | An account |
| Run it for a clinic, an insurer or a health app | [Theta for organizations](#for-organizations): private deployment or a standardization API | [support@thetahealth.ai](mailto:support@thetahealth.ai?subject=Theta%20for%20organizations) |

## Quick start: Docker and one API key

The app and your records run on your machine; a cloud model reads your documents and writes the answers. Install Docker with Compose (on Windows, use a WSL 2 terminal), then:

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
./deploy.sh
```

1. **Paste one key.** Open the setup link the script prints and enter a key from [OpenRouter](https://openrouter.ai/keys), [OpenAI](https://platform.openai.com/api-keys), [Gemini](https://aistudio.google.com/apikey), [Anthropic](https://platform.claude.com/settings/keys), DeepSeek, DashScope, or any OpenAI-compatible gateway whose model reads images (report photos are images). The key is saved only after a real request through it succeeds; **Settings → Model** changes it later. To skip the page, give the key on the first run: `OPENROUTER_API_KEY=sk-or-... ./deploy.sh`.
2. **Sign in and ask.** Open `http://localhost:18060` and sign in as `you@mirobody.ai`, code `111111`, on the Email code tab. Ask **"How has my cholesterol changed?"** The demo holds **2,022 readings** across your record and `mom@mirobody.ai`'s, shared with you view-only.
3. **Add a report.** Upload a synthetic sample from [`demo/upload/`](demo/) on the Data page and watch it join the trend. Before you add real records, apply the [server settings](https://docs.mirobody.ai/en/deployment/production) on a fresh install.

`docker compose exec mirobody mirobody doctor` names the model each part of the app uses; `--probe` sends each a real request. A key added to `.env` by hand takes `docker compose up -d`, not `restart`. Your documents and questions go to the vendor whose key you paste; names and units are standardized on your machine ([what stays where](#what-stays-on-your-machine)).

→ [Self-host guide](https://docs.mirobody.ai/en/self-host) · [Walkthrough](docs/walkthrough.md) · [Which model to choose](docs/model-choice.md)

## Try the full app in Codespaces

Run the web app in your browser with your own model API key. GitHub prepares the environment; you do not need to install Docker or Python on your computer.

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/thetahealth/mirobody?quickstart=1)

1. **Create the codespace** and wait for the automatic setup to finish in its terminal. It starts the app, Postgres, the worker and the synthetic demo data.
2. **Open the setup link printed in the terminal** and enter your own model API key, as in the [quick start](#quick-start-docker-and-one-api-key). The forwarded app port is private by default.
3. **Sign in** as `you@mirobody.ai`, code `111111`, on the Email code tab, and ask **"How has my cholesterol changed?"**
4. **Upload a synthetic sample** from [`demo/upload/`](demo/) on the Data page, or switch to mom's record and ask again.

The app and its records run in GitHub's cloud; the model service receives the documents and questions it processes. Use the included synthetic data to explore. Codespaces has [usage limits and billing](https://docs.github.com/en/billing/concepts/product-billing/github-codespaces); model usage is billed by your model provider. Stop the codespace when you finish.

## Run everything 100% locally

**The app, records and models all run on your own machine. No model API key needed.** Docker with Compose starts the stack and [llama.cpp](https://github.com/ggml-org/llama.cpp), with a small answering model and a document reader:

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
COMPOSE_PROFILES=local-cpu ./deploy.sh
```

Allow 16 GB of memory, at least 8 GB of it for Docker. No GPU is required; on Windows, run the commands in a WSL 2 terminal. The first start needs a network connection to download container images and model weights; if the registry is unreachable, see [the mirror option](docs/quickstart.md#when-it-does-not-come-up). After those downloads, document reading, standardization and answers run locally. CPU answers can take minutes; [Mac, NVIDIA and Windows options](docs/local-models.md) explain how to use your GPU.

Open the app link the script prints. The local models are already selected; sign in with the same demo account above, ask a question or upload a sample. [Which model to choose](docs/model-choice.md) compares the local options.

<p align="center">
  <img src="docs/images/setup-demo.gif" alt="The first-run page: a model name edited beside an OpenRouter key, then 100% on this machine: the page finds the llama.cpp server, lists the models it serves, and both models are ready" width="880">
</p>

Chat calculations take the original queried data directly. A cloud model's
code runs as JavaScript inside the app, with nothing to set up; a model on your
own hardware computes in Python in a local Docker container when the app can
reach a Docker daemon. [Setup and data flow](docs/python-analysis.md) cover
both. Query views provide their built-in statistics without either.

→ [Run models locally](https://docs.mirobody.ai/en/local-models) · [Deploy on a server](https://docs.mirobody.ai/en/deployment/production)

## Run without Docker

**No container, and nothing pulled from a registry.** On Debian or Ubuntu, PostgreSQL with pgvector comes from the distribution's own packages, in whichever major version the release ships (16 on Ubuntu 24.04, 17 on Debian 13, 18 on Ubuntu 26.04), and the app runs straight from the checkout. It is the same install the Codespaces path performs:

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
scripts/install_native.sh   # PostgreSQL, pgvector, the Python package, a .env
scripts/start_native.sh     # the worker and the app on port 18060
```

Open the link it prints and sign in as `you@mirobody.ai`, code `111111`: the demo record is seeded already. A model key from the printed setup link adds document extraction and answers. `install_native.sh` installs system packages with `sudo` and writes one sudoers rule for the `postgres` account, and says so as it runs.

The local models belong to the Docker path, so this one answers through a model service. Everything else matches the Docker + key column in [what stays on your machine](#what-stays-on-your-machine): the records live in the PostgreSQL you just installed, and a name to a code never leaves the machine.

## What you can do

- **Compare reports across labs.** PDFs, phone photos and spreadsheets, 23 file types in all, land in one history. Every reading links to the page it was read from.
- **Bring in everyday data.** Import an Apple Health export, or connect Garmin, Oura and Whoop.
- **Look after your family.** Invite someone who shares their own record, or keep one for a parent who never signs in.
- **Write a health journal.** `headache since last night, BP 150/95, no fever` becomes a coded complaint and two coded readings; "no fever" is not logged as a fever.
- **Explore genetic data.** Upload a 23andMe, AncestryDNA or WeGene export, or a VCF, and ask by rsID, gene or region. Drug questions get the matching [CPIC](https://cpicpgx.org/) guideline coverage, never a change of medication.
- **Use your own agent.** Connect Claude Code, Codex or Cursor over MCP, or embed the offline engine in Python.

Mirobody does not diagnose or prescribe, and its answers are not medical advice.

## Care for your family

<p align="center">
  <picture>
    <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="docs/images/care-circle-sharing-mobile-dark.svg">
    <source media="(max-width: 640px)" srcset="docs/images/care-circle-sharing-mobile.svg">
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/care-circle-sharing-dark.svg">
    <img src="docs/images/care-circle-sharing.svg" alt="Invite a family member; they choose whether you may view or edit their own record; ask about the record they share. A family member who does not sign in can be managed by you until they take over and choose your access" width="920">
  </picture>
</p>

Joining a care circle shares nothing by itself. Each member decides whether others may view or edit their own record. A parent who never signs in can be managed by you until they claim the record and choose what you keep. [See it in the walkthrough](docs/walkthrough.md).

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
| **② Standardize** | `A1c`, `HbA1c` and `Glycated Hemoglobin` resolve to one code, units to one standard, offline: readings from scattered sources land as clean rows in one table. A name it cannot place stays unresolved. | [`engine/`](mirobody/engine/) · [`standardize/`](mirobody/standardize/) |
| **③ Agent** | Answers come from tools that query that table, not from the model's memory: trends, comparisons across labs and devices, a chart. Every number traces to its file, so you can check it instead of taking it on trust. | [`agent/`](mirobody/agent/) |

The model reads documents and reasons; the codes and units come from vocabularies bundled with the package, never from the model. [How a reading is standardized, step by step](docs/site/standardization.md) · [How a reading moves through the pipeline](docs/pipeline.md).

## One test, many names

A 2019 checkup prints *Hemoglobin 13.5 g/dL*. A 2024 report from another hospital prints *血红蛋白 135 g/L*. Side by side they look like two different tests and a tenfold jump; they are the same test with the same value. Medicine has shared codes for exactly this problem, and most people have never heard of them. They are what lets Mirobody turn a decade of scattered reports into one trend:

| Standard | What it gives a code to | In Mirobody | Maintained by |
| --- | --- | --- | --- |
| [LOINC](https://loinc.org/) | Every lab test and clinical measurement | `Hemoglobin`, `HGB`, `血红蛋白` and `ヘモグロビン` all become `718-7`, haemoglobin in blood | [Regenstrief Institute](https://www.regenstrief.org/), free to use |
| [UCUM](https://ucum.org/) | Units of measure, and the arithmetic between them | `13.5 g/dL` and `135 g/L` are the same amount, converted by UCUM's own factors | Regenstrief Institute and the UCUM Organization |
| [ICPC-3](https://icpc-3.info/) | Symptoms, complaints and reasons for a visit | A journal entry `headache` becomes `NS01`, and `high blood pressure` becomes `KD73`, in any of the languages the resolver reads | WONCA, the World Organization of Family Doctors |

What that gives you:

- **Reports from different labs line up.** One code per test means one trend, whatever each lab printed and in whatever language.
- **A unit change is not a jump.** Values convert by the standard's factors, never by a model's guess.
- **Your agent asks by code, not by spelling.** "HbA1c" and "糖化血红蛋白" are one question with one answer.
- **Your record stays readable elsewhere.** Hospital and research systems that use these codes can read the same rows, and genotypes export as [FHIR](https://hl7.org/fhir/).
- **A name it cannot place stays unresolved.** `血脂` (blood lipids) names a category, not one test, so it gets no code rather than a guess.

→ [Medical codes in plain words](https://docs.mirobody.ai/en/concepts/standards) · [How a reading is standardized](docs/site/standardization.md)

## Try the engine with one command

See the codes for yourself. With [uv installed](https://docs.astral.sh/uv/getting-started/installation/), paste this into your terminal:

```bash
uvx --python 3.12 mirobody resolve "LDL cholesterol" 血红蛋白 ヘモグロビン "Total Kolesterol" 血脂
```

No repository clone, Docker, model or API key. uv prepares Python and the package for you; the first run needs a network connection to download them. The resolver then works offline from the bundled vocabulary.

`血红蛋白` and `ヘモグロビン` both resolve to `718-7`. `血脂` stays unresolved: it names a category, not one test. The same engine standardizes names and units across the full app.

<p align="center">
  <img src="docs/images/resolve-demo.gif" alt="mirobody resolve: Chinese and Japanese names for haemoglobin resolve to the same LOINC code, while a broad category stays unresolved" width="880">
</p>

Give the same engine to your AI agent. In Claude Code:

```bash
claude mcp add mirobody -- uvx --python 3.12 mirobody mcp
```

In a default Windows PowerShell window, run `claude.cmd` instead of `claude`
([why](docs/quickstart.md#when-it-does-not-come-up)).

Your agent can then standardize any name, reading, unit or complaint you paste, on your machine and without a key. Reading a whole report also needs `mirobody[parse]` and a model key. [Other MCP clients](https://docs.mirobody.ai/en/tools/mcp-integration#local-terminology-over-stdio) take the same command.

→ [Use the engine from Python or MCP](docs/quickstart.md#a--the-library)

## What stays on your machine

Where the app runs and where the model runs are separate choices. Mirobody does not report usage anywhere.

| | Docker + a model key | Codespaces + a model key | 100% on this machine |
| --- | --- | --- | --- |
| App and stored records | on your machine | in your codespace on GitHub's cloud | on your machine |
| Documents and questions sent for model processing | sent to your model vendor, under its terms | sent to your model vendor, under its terms | stay on your machine |
| A name to a code, a unit to UCUM (**② Standardize**) | on your machine, with no network | in the codespace, from the bundled vocabulary | on your machine, with no network |
| Model weights | managed by the model vendor | managed by the model vendor | downloaded once from Hugging Face |

The command-line resolver also runs on your machine without a model or network access after its initial download.

Device vendors see data only after you link one. Before this reaches a network you do not control, read [SECURITY.md](SECURITY.md): it lists every address the server can call.

## Mirobody and Theta

Mirobody is open source, and it is also the health data engine behind [Theta](https://www.thetahealth.ai/), Theta Health's personal health app on the web and mobile. Each keeps one standardized, traceable record per person. They differ in who runs it and in which indicator system comes with it:

| | **Mirobody, open source** | **Theta** | **Theta for organizations** |
| --- | --- | --- | --- |
| What it is | This repository: the engine and a web app you run yourself | Your Mirobody on the web and in the Theta mobile app | Theta on your own infrastructure, or its standardization as an API |
| Who runs it | You, on your machine or server | Theta Health | Your organization, in its own cloud or data center; Theta Health runs the API |
| Indicators and standardization | LOINC, UCUM and ICPC-3 as their publishers release them, plus report spellings the community adds one reviewed row at a time | Theta Health's in-house indicator system: 600,000+ raw indicator names mapped to 1,000+ standard indicators, each with its unit, reference ranges and conversion rules; advanced indicators such as Body Age and Fracture Risk | The same in-house indicator system |
| Professional system | — | — | Included, for your team |
| Cost | Free, under Apache 2.0 | Free to start; paid Pro plan | By agreement |
| Start | [Quick start](#quick-start-docker-and-one-api-key) | [Theta Web](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme_theta) · [Theta app](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme_theta) | [support@thetahealth.ai](mailto:support@thetahealth.ai?subject=Theta%20for%20organizations) |

Theta's app and web offer advanced indicators and broader standardization through internal, closed-source Mirobody capabilities, beyond this open-source edition.

### For organizations

Clinics, checkup centers, insurers and health apps that keep health data for many people can work with Theta Health in two ways:

- **Theta, privately deployed.** The whole platform runs in your own cloud or data center, so the records are stored on infrastructure you control. It comes with the in-house indicator system and a professional system for your team.
- **A standardization API.** Send the indicator names, values and units your systems already hold, from any lab, device or language, and get them back as standard indicators, one unit each, from the same indicator system Theta uses.

Write to [support@thetahealth.ai](mailto:support@thetahealth.ai?subject=Theta%20for%20organizations) with what you need. The open-source edition stays free for anyone to run, organizations included.

## Build on Mirobody

| You want | Start here |
| --- | --- |
| Your record in Claude Code, Codex, Cursor or Gemini CLI | In the running app, **Settings → MCP link** (valid for 10 days by default), then [one line per client](https://docs.mirobody.ai/en/tools/mcp-integration) |
| The offline engine as tools in any MCP client, with no app | `uvx --python 3.12 mirobody mcp` over stdio ([client setup](https://docs.mirobody.ai/en/tools/mcp-integration#local-terminology-over-stdio)) |
| Mirobody inside DeepSeek Harness | [dsh-plugin-mirobody](https://github.com/zwbao/dsh-plugin-mirobody), a community plugin by zwbao: the offline engine and your record's read-only tools, with a Mirobody tab |
| Names and units resolved in your own code | `pip install mirobody`: offline, no key, numpy the only dependency ([library guide](docs/quickstart.md#a--the-library)) |
| Your coding agent taught the workflow | `npx skills add thetahealth/mirobody --skill standardize-health-data` ([skills](skills/README.md)) |
| A new device provider or tool | Drop a file into `mirobody/collect/providers/` or `mirobody/agent/tools/` ([CONTRIBUTING](CONTRIBUTING.md)) |
| Try the app without deploying | [Mirobody Web demo](https://chat.mirobody.ai/demo?ref=github-readme&lang=en), using the same [synthetic demo files](demo/README.md) |

Over MCP the stack serves tools scoped to the signed-in person: four read your record (readings, medications, genotypes, pharmacogenomics), three resolve names and units, and two search medical reference material when the deployment has a knowledge source.

The stdio server is published to the official MCP Registry as `ai.thetahealth/mirobody` with every release. Directories that read the registry list it too, such as [mcprush](https://mcprush.com/thetahealth/mirobody-mcp) and [AddonAudit](https://addonaudit.com/addon/ai-thetahealth-mirobody/), which runs it in a sandbox. Each picks up a new version on its own schedule, so take the install line from this README.

After `pip install mirobody`, use the same engine from Python:

```python
from mirobody.engine import resolve, resolve_reading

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
| **63,416 LOINC 2.83 codes** cut by rule and **1,023,273 names** pointing at them, including LOINC's own 21 languages; report spellings the index misses are added one reviewed row at a time | [`fhir_loinc_bundle.NOTICE`](mirobody/res/loinc/fhir_loinc_bundle.NOTICE) · [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) · [How a reading is standardized](docs/site/standardization.md) |
| **345 UCUM units** with dimensional analysis, and **902 catalogue members for device and laboratory indicators** | [Standardization](docs/standardization.md) · [Device crosswalk](docs/device-crosswalk.md) |
| 23andMe, AncestryDNA, WeGene, MyHeritage and FamilyTreeDNA exports and VCF on GRCh37 and GRCh38 decode to **the same 13 calls across 12 genes**, tested on public 1000 Genomes samples shipped in the package | [`test_packaged_examples.py`](benchmarks/genomics/test_packaged_examples.py) · [Public genotype examples](mirobody/testing/genomics/README.md) |
| The package names its vocabulary: `mirobody.BUNDLE_VERSION` is `loinc-2.83+2026.10.27-126ecba69782` | `python -c "import mirobody; print(mirobody.BUNDLE_VERSION)"` |
| Public health-agent benchmarks: [ESL-Bench](https://huggingface.co/datasets/mirobody/ESL-Bench), [MedHall-Bench](https://huggingface.co/datasets/mirobody/MedHall-Bench), [MedHarm-Bench](https://huggingface.co/datasets/mirobody/MedHarm-Bench) | [`mirobody-eval`](https://github.com/thetahealth/mirobody-eval) · [`benchmarks/`](benchmarks/README.md) |

## Contributing

The most useful contribution is a term the resolver gets wrong. Run `mirobody resolve "<term>"`; if the answer is wrong or empty, [report it](https://github.com/thetahealth/mirobody/issues/new?template=wrong-term.yml) or send a fix with a test case. That is how the vocabulary grows into new languages: Russian panel and Estonian vitamin terms arrived in [#88](https://github.com/thetahealth/mirobody/pull/88) and Turkish lab-report spellings in [#140](https://github.com/thetahealth/mirobody/pull/140), each one row of [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) and one test case per term. [CONTRIBUTING.md](CONTRIBUTING.md) has the setup and the checks.

Writing about Mirobody? The recordings, diagrams and screenshots in [`docs/images`](./docs/images/README.md) ship under Apache-2.0 and are ready to use in an article or a post; the index says what each one shows.

Built on [HL7 FHIR](https://hl7.org/fhir/), [LOINC](https://loinc.org/) from the [Regenstrief Institute](https://www.regenstrief.org/), [UCUM](https://ucum.org/), [ICPC-3](https://icpc-3.info/) (WONCA), [CPIC](https://cpicpgx.org/), [llama.cpp](https://github.com/ggml-org/llama.cpp) and [deepagents](https://github.com/langchain-ai/deepagents), with thanks. Terminology licences: [`LICENSE-3RD-PARTY`](LICENSE-3RD-PARTY).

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
