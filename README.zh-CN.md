<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/mirobody-icon-dark.svg">
  <img src="docs/images/mirobody-icon.svg" alt="Mirobody" width="72">
</picture>

# Mirobody

**你的健康数字分身。**

同一套标准，汇聚每一个来源，映出完整的你——让长期记录成为理解健康走向的依据。<br>
Mirobody 汇集你的全部健康数据——体检报告、穿戴设备、照片和基因文件，把名称和单位统一到同一套标准，再让 AI 智能体基于这份记录回答，每个数字都附带来源。<br>
本仓库是开源版：用一个模型 API Key 或本地模型，在你自己的机器上运行。

**[English](README.md)** · **中文** · **[日本語](README.ja.md)** · **[Русский](README.ru.md)**

[![PyPI](https://badgen.net/pypi/v/mirobody?label=PyPI&color=3775A9&icon=pypi)](https://pypi.org/project/mirobody/)
[![License: Apache-2.0](https://badgen.net/badge/license/Apache-2.0/blue)](LICENSE)
[![GitHub stars](https://badgen.net/github/stars/thetahealth/mirobody?icon=github&label=stars)](https://github.com/thetahealth/mirobody/stargazers)
[![Glama](https://glama.ai/mcp/servers/thetahealth/mirobody/badges/score.svg)](https://glama.ai/mcp/servers/thetahealth/mirobody)

**[▶ 在线体验](https://chat.mirobody.cn/demo?ref=github-readme&lang=zh-cn)** · **[快速开始](#快速开始用-docker-和一个-api-key)** · **[100% 本地部署](#100-在本机运行)** · **[其他运行方式](#其他运行方式)**

</div>

<p align="center">
  <img src="docs/images/ask-own-demo.zh-CN.gif" alt="用中文问胆固醇怎么变化：agent 实时显示每一步，把三份用不同写法记录同一项检查的报告画成一条趋势，点开数字下的虚线就能看到读数和它出自的文件" width="880">
</p>
<p align="center"><em>不同医院，不同写法。放进同一条趋势，回看每个数值的来源。</em></p>

## 快速开始：用 Docker 和一个 API Key

应用和你的记录运行在自己的机器上，云端模型负责读文档、写回答（想让模型也留在本机，见 [100% 在本机运行](#100-在本机运行)）。安装带 Compose 的 Docker（Windows 请在 WSL 2 终端里执行），然后运行：

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
./deploy.sh
```

不想 clone，也可以直接用 Docker Hub 上的镜像，每个版本都会发布：

```bash
mkdir mirobody && cd mirobody
docker run --rm --user "$(id -u):$(id -g)" -v "${PWD}:/out" thetahealth4mirobody/mirobody mirobody init /out
docker compose up -d
```

`init` 会写出 `compose.yaml` 和一个带本次安装新密钥的 `.env`（[详细说明与升级](docs/quickstart.zh-CN.md#docker-only)）。连不上 Docker Hub 时请用 `./deploy.sh`，它会换用镜像源。

1. **填一个 Key。** 打开 `deploy.sh` 或 `init` 打印的设置链接，填入 [OpenRouter](https://openrouter.ai/keys)、[OpenAI](https://platform.openai.com/api-keys)、[Gemini](https://aistudio.google.com/apikey)、[Anthropic](https://platform.claude.com/settings/keys)、DeepSeek、DashScope 的 Key，或任何 OpenAI 兼容网关的 Key（网关背后的模型要能读图）。Key 经一次真实请求验证通过后才会保存。想跳过设置页，首次运行时直接带上 Key：`OPENROUTER_API_KEY=sk-or-... ./deploy.sh`。
2. **登录并提问。** 打开 `http://localhost:18060`，在「邮箱验证码」标签用 `you@mirobody.ai` 和验证码 `111111` 登录，问**「我的胆固醇有什么变化？」**示例包含 **2,022 条读数**：你自己的档案，以及 `mom@mirobody.ai` 以只读方式共享给你的档案。
3. **加一份报告。** 在「数据」页上传 [`demo/upload/`](demo/) 里的一份合成样例，看它汇入同一条趋势。放真实记录之前，请先按[服务器部署设置](https://docs.mirobody.ai/zh/deployment/production)配置好。

`docker compose exec mirobody mirobody doctor` 会列出应用各部分选用的模型，加 `--probe` 会对每个模型发一次真实请求。手动写进 `.env` 的 Key 要运行 `docker compose up -d` 才生效，`restart` 不会重新读取。→ [自部署指南](https://docs.mirobody.ai/zh/self-host) · [完整演示](docs/walkthrough.zh-CN.md) · [如何选择模型](docs/model-choice.zh-CN.md)

## 100% 在本机运行

**应用、你的记录和模型全部运行在自己的机器上，不需要模型 API Key。** Docker Compose 会启动应用和 [llama.cpp](https://github.com/ggml-org/llama.cpp)，llama.cpp 带两个模型：一个回答问题，一个读文档。

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
COMPOSE_PROFILES=local-cpu ./deploy.sh
```

需要 16 GB 内存，其中至少 8 GB 分配给 Docker；不需要显卡，Windows 请在 WSL 2 终端里执行。首次启动会下载容器镜像和模型权重，之后读文档、标准化和回答都在本机完成；只用 CPU 时，一次回答可能要几分钟。打开脚本输出的链接，用快速开始里的演示账号登录，就可以提问。

脚本启动的是小号。设置页三档都提供，并标出适合这台机器的一档：

| 档位 | 回答模型 | 下载量（含 GLM-OCR） | 运行条件 |
| --- | --- | --- | --- |
| **小号**，默认 | MiniCPM5-2B | 约 4.1 GB | 16 GB 内存，无需显卡 |
| **中号** | MiniCPM5-15B-A2.5B | 约 10.6 GB | 24 GB 内存的 Mac，或 16 GB 显存的 NVIDIA 显卡 |
| **大号** | Qwen4-35B-A3B | 约 31.0 GB | 48 GB 内存的 Mac，或 24 GB 显存的 NVIDIA 显卡加 32 GB 内存 |

三档都用 GLM-OCR 读文档。有 NVIDIA 显卡时运行 `COMPOSE_PROFILES=local ./deploy.sh`。Apple 芯片的 Mac 要在本机直接运行 llama.cpp，因为 Docker 容器用不了 Mac 的显卡：[Mac、NVIDIA 和 Windows 的配置](docs/local-models.zh-CN.md#quick-start)。

<p align="center">
  <img src="docs/images/setup-demo.zh-CN.gif" alt="首次设置页：在 OpenRouter 的 Key 旁边修改模型名；再选择 100% 在本机运行：在 48 GB 的 Mac 上，页面推荐大号 Qwen4-35B-A3B，找到 llama.cpp 服务，加载两个模型后就绪" width="880">
</p>

→ [本地运行模型](https://docs.mirobody.ai/zh/local-models) · [如何选择模型](docs/model-choice.zh-CN.md) · [实测数据](benchmarks/local_models/README.md)

## 其他运行方式

- **不用 Docker：** 在 Debian 13、Ubuntu 24.04 或 26.04 上运行 `scripts/install_native.sh`（[步骤](docs/quickstart.zh-CN.md#without-docker)）。
- **在浏览器里：** 用同一个 Key，在 [GitHub Codespaces](https://codespaces.new/thetahealth/mirobody?quickstart=1) 里打开同一个应用（[步骤](https://docs.mirobody.ai/zh/quickstart#try-it-in-codespaces)）。
- **只用引擎：** [一条命令](#一条命令体验标准化引擎)，不需要模型和 Key。
- **什么都不运行：** 中国大陆用户在微信中搜索「Mirobody」小程序；其他地区用 [Theta Web](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme&lang=zh-cn) 或 [Theta 移动 App](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme) 管理自己的记录。机构请看 [Mirobody 与 Theta](#mirobody-与-theta)。

## 你可以做什么

- **跨医院比较报告。** PDF、手机照片、表格等 23 种文件类型汇入同一份记录，每条读数都能回到它所在的那一页。
- **汇入日常数据。** 导入 Apple Health 导出包，或连接 Garmin、Oura、Whoop。
- **照顾家人。** 每位成员自己决定谁能看自己的档案；不登录的长辈可以由你代管（[具体规则](#照顾家人)）。
- **记健康日记。** 一句 `昨晚开始头疼，血压150/95，没发烧` 会变成一条带编码的症状和两条带编码的读数，「没发烧」不会被记成发烧。
- **查询基因数据。** 上传 23andMe、AncestryDNA、WeGene 的原始数据或 VCF，按 rsID、基因或区间查询；用药相关问题只给出 [CPIC](https://cpicpgx.org/) 指南的覆盖情况，不建议调整用药。
- **接入你自己的 agent。** 通过 MCP 连接 Claude Code、Codex 或 Cursor，或在 Python 里直接调用离线引擎。

Mirobody 不做诊断、不开处方，回答不构成医疗建议。

## 照顾家人

<p align="center">
  <picture>
    <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="docs/images/care-circle-sharing-mobile-dark.zh-CN.svg">
    <source media="(max-width: 640px)" srcset="docs/images/care-circle-sharing-mobile.zh-CN.svg">
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/care-circle-sharing-dark.zh-CN.svg">
    <img src="docs/images/care-circle-sharing.zh-CN.svg" alt="邀请家人，由本人决定是否允许查看或编辑自己的档案，再查询获准的档案；不自行登录的家人可先由你代管，接管后由本人重新决定你的权限" width="920">
  </picture>
</p>

加入关爱圈本身不共享任何数据。每位成员自己决定别人能否查看或编辑自己的档案，别人无法替本人做这个决定。不登录的长辈，档案可以由你代管；等本人想自己登录时，认领档案，再决定给你留什么权限：编辑、查看，或者不留。演示里，`mom@mirobody.ai` 把档案以只读方式共享给你：你可以就这份档案提问，但不能修改。

→ [在完整演示里看一遍](docs/walkthrough.zh-CN.md) · [把共享规则打印成一张表](examples/06_care_circle_rules.py)

## 收集 · 标准化 · 智能体

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/collect-standardize-agent-dark.zh-CN.svg">
  <img src="docs/images/collect-standardize-agent.zh-CN.svg" alt="收集报告、设备数据和基因数据；统一名称与单位，让不同来源可比较；在整份记录上提问，每个回答都能追溯来源" width="920">
</picture>
</p>

| 阶段 | 做什么 | 在哪 |
| --- | --- | --- |
| **① 收集 Collect** | 化验单、设备、照片、基因文件和日记从各个来源汇入；每条读数都保留它来自的文件。 | [`collect/`](mirobody/collect/) |
| **② 标准化 Standardize** | `A1c`、`HbA1c`、`糖化血红蛋白` 解析为同一个编码，单位统一到同一标准，全程离线：来源各异、写法杂乱的指标，清晰统一地落进同一张表。无法确定的名称保持未解析。 | [`standardize/`](mirobody/standardize/) |
| **③ 智能体 Agent** | 智能体调用工具查这张表来回答，而不是凭模型记忆：看趋势、跨医院和设备比较、画图。每个数字都能追溯到原始文件，可以核对，不必盲信。 | [`agent/`](mirobody/agent/) |

2019 年的体检报告写着 *Hemoglobin 13.5 g/dL*，2024 年另一家医院的报告写着 *血红蛋白 135 g/L*：看上去是两项检查、数值差了十倍，其实是同一项检查、同一个数值。三套公开的医学编码能把这一点说清楚；编码来自随包发布的词表（[`kernel/`](mirobody/kernel/)，三个阶段共用的库），不由模型生成：

- **[LOINC](https://loinc.org/)** 给化验项目编码：`Hemoglobin`、`HGB`、`血红蛋白`、`ヘモグロビン` 都是 `718-7`。
- **[UCUM](https://ucum.org/)** 给单位编码，并负责单位之间的换算：`13.5 g/dL` 和 `135 g/L` 是同一个量。
- **[ICPC-3](https://icpc-3.info/)** 给症状编码：日记里的 `头疼` 记为 `NS01`。

→ [医学编码简明介绍](https://docs.mirobody.ai/zh/concepts/standards) · [一条读数怎样被标准化](docs/site/standardization.zh-CN.md) · [完整流程](docs/pipeline.md)（英文）

## 一条命令体验标准化引擎

不用克隆仓库，也不需要 Docker、模型或 Key。[安装 uv](https://docs.astral.sh/uv/getting-started/installation/) 后运行：

```bash
uvx --python 3.12 mirobody resolve "LDL cholesterol" 血红蛋白 ヘモグロビン "Total Kolesterol" 血脂
```

`血红蛋白` 和 `ヘモグロビン` 都得到 `718-7`。`血脂` 保持未解析，因为它是一个类别，不是一项具体检查。首次运行会下载安装包，之后解析器离线工作。

<p align="center"><img src="docs/images/resolve-demo.zh-CN.gif" alt="mirobody resolve：血红蛋白与ヘモグロビン得到同一个 LOINC 编码，宽泛的类别保持未解析" width="880"></p>

把同一个引擎交给你的 AI agent，同样不需要 Key。在 Claude Code 里运行（Windows PowerShell 里用 `claude.cmd`；[其他 MCP 客户端](https://docs.mirobody.ai/zh/tools/mcp-integration#通过-stdio-使用本地术语工具)用同一条命令）：

```bash
claude mcp add mirobody -- uvx --python 3.12 mirobody mcp
```

## 接入你自己的应用和 agent

| 你想要 | 从这里开始 |
| --- | --- |
| 在 Claude Code、Codex、Cursor 或 Gemini CLI 里查询你的记录 | 在运行中的应用里打开**设置 → MCP 链接**（默认 10 天有效），再按[各客户端的一行配置](https://docs.mirobody.ai/zh/tools/mcp-integration) |
| 不运行应用，把离线引擎作为工具交给任意 MCP 客户端 | 通过 stdio 运行 `uvx --python 3.12 mirobody mcp`（[客户端配置](https://docs.mirobody.ai/zh/tools/mcp-integration#通过-stdio-使用本地术语工具)） |
| 在 DeepSeek Harness 里使用 Mirobody | 社区插件 [dsh-plugin-mirobody](https://github.com/zwbao/dsh-plugin-mirobody)（作者 zwbao） |
| 在自己的代码里解析名称和单位 | `pip install mirobody`：离线、无需 Key，只依赖 numpy（[库的用法](docs/quickstart.zh-CN.md#a--the-library)） |
| 让你的编码 agent 学会这套流程 | `npx skills add thetahealth/mirobody --skill standardize-health-data`（[skills](skills/README.md)） |
| 新增设备 provider 或工具 | 把文件放进 `mirobody/collect/providers/` 或 `mirobody/agent/tools/`（[CONTRIBUTING](CONTRIBUTING.md)） |

应用通过 MCP 提供的每个工具，都限定在当前登录者的范围内。stdio 服务以 `ai.thetahealth/mirobody` 收录在官方 MCP Registry；各个目录按自己的节奏同步，安装命令请以这里为准。

```python
from mirobody import resolve, resolve_reading

resolve("血红蛋白").loinc                                     # '718-7'   任何语言，同一个编码
resolve_reading("total cholesterol", "5.0", "mmol/L").loinc  # '14647-2' 单位决定编码……
resolve_reading("total cholesterol", "193", "mg/dL").loinc   # '2093-3'  ……质量浓度，不是摩尔浓度
resolve("中性粒细胞百分比").loinc                               # '26511-6' Neutrophils/Leukocytes
resolve("血脂").resolved                                     # False    一个类别，不是一项检查
```

### 每一个数字，都可以复现

| 说法 | 怎么验证 |
| --- | --- |
| **803/803**：常规体检会打印的项目，覆盖英文、中文、日文、俄文、爱沙尼亚文和土耳其文 | 运行 [`test_engine_coverage.py`](mirobody/tests/test_engine_coverage.py) 会打印分数 |
| LOINC 2.83 的 **65,841 个编码**，指向它们的名称共 **1,059,621 条**：LOINC 自带的 21 种语言，加上经审核一行行补充的报告写法 | [`fhir_loinc_bundle.NOTICE`](mirobody/res/loinc/fhir_loinc_bundle.NOTICE)（英文） · [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) |
| **345 个 UCUM 单位**，带量纲分析；**902 个设备与实验室指标目录条目** | [标准化详解](docs/standardization.zh-CN.md) · [设备对照表](docs/device-crosswalk.md)（英文） |
| 23andMe、AncestryDNA、WeGene、MyHeritage、FamilyTreeDNA 的导出和 GRCh37/GRCh38 的 VCF，在随包附带的 1000 Genomes 公开样本上解析出**同样的 13 个位点（12 个基因）** | [`test_packaged_examples.py`](benchmarks/genomics/test_packaged_examples.py) · [公开基因样本说明](mirobody/testing/genomics/README.md)（英文） |
| 包会说明是哪份词表在回答：`mirobody.BUNDLE_VERSION` 是 `loinc-2.83+2026.12.15-ec3372e434ed` | `python -c "import mirobody; print(mirobody.BUNDLE_VERSION)"` |
| 公开的健康 agent 评测集：[ESL-Bench](https://huggingface.co/datasets/mirobody/ESL-Bench)、[MedHall-Bench](https://huggingface.co/datasets/mirobody/MedHall-Bench)、[MedHarm-Bench](https://huggingface.co/datasets/mirobody/MedHarm-Bench) | [`mirobody-eval`](https://github.com/thetahealth/mirobody-eval) · [`benchmarks/`](benchmarks/README.md)（英文） |

## 什么留在你的机器上

应用、你的记录，以及名称到编码的每一步转换，始终留在本机（用 Codespaces 时则在 GitHub 云上你的 codespace 里）。用云端 Key 时，需要模型读的文档和提问会发给该服务商，受其条款约束；用本地模型时，这些也不离开本机。只有在你连接设备之后，设备厂商才会收到数据；Mirobody 不上报任何使用情况。→ [离开这台机器的数据](https://docs.mirobody.ai/zh/self-host#what-leaves-the-machine) · [服务端会访问的所有地址](SECURITY.md)（英文）

## Mirobody 与 Theta

把足够多的数据、标准化足够久，一样新东西便会浮现：一份关于同一个人体的、完整而连续的记述。我们称之为你的 Mirobody。它可以放在三个地方：

- **放在自己的机器上，用这个仓库。** Apache 2.0 免费：你自己运行，记录由你自己掌握。
- **交给 [Theta](https://www.thetahealth.ai/) 保管。** Theta 是 Theta Health 的个人健康应用，有[网页版](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme_theta&lang=zh-cn)和[移动 App](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme_theta)，Mirobody 是它背后的健康数据引擎。中国大陆用户可以在微信中搜索「Mirobody」小程序。
- **放在你的机构里。** Theta Health 可以把 Theta 私有化部署在你自己的云或机房里，也可以用 API 提供它的标准化能力，两种方式都用 Theta 自建的指标体系。请发邮件到 [support@thetahealth.ai](mailto:support@thetahealth.ai?subject=Theta%20for%20organizations)。

**同一个引擎，两套标准。** 开源版与 Theta 的区别在标准化这一步。两者都把读数对到一份整理好的清单上，不同的是清单本身和匹配方式：

- **开源版 · 公开标准。** 化验用 LOINC，症状用 ICPC-3，单位用 UCUM。离线按规则匹配，同样的输入每次得到同样的结果，每个代码人人可查。
- **Theta · 闭源标准。** 医学团队整理的 1,000+ 项指标，覆盖真实数据里出现过的 600,000+ 个原始名称，每项都带单位、参考范围和换算规则。由模型把每个名称匹配到其中一项，经医生审核、用户确认。身体年龄、骨折风险等高阶指标建立在这套体系之上，属于内部闭源的 Mirobody 能力，开源版不包含。

→ [三者对照](https://docs.mirobody.ai/zh#mirobody-and-theta)

## 参与贡献

最有价值的贡献，是找出解析器答错的术语。`mirobody resolve "<术语>"` 答错或答不出时，[提交 issue](https://github.com/thetahealth/mirobody/issues/new?template=wrong-term.yml)，或给 [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) 加一行并附上测试用例：俄文、爱沙尼亚文（[#88](https://github.com/thetahealth/mirobody/pull/88)）和土耳其文（[#140](https://github.com/thetahealth/mirobody/pull/140)）就是这样加进来的。环境搭建和检查命令见 [CONTRIBUTING.md](CONTRIBUTING.md)（英文）。[`docs/images`](./docs/images/README.zh-CN.md) 里的动图和示意图以 Apache-2.0 提供，写文章、发帖可以直接用。

本项目基于 [HL7 FHIR](https://hl7.org/fhir/)、[Regenstrief Institute](https://www.regenstrief.org/) 的 [LOINC](https://loinc.org/)、[UCUM](https://ucum.org/)、[ICPC-3](https://icpc-3.info/)（WONCA）、[CPIC](https://cpicpgx.org/)、[llama.cpp](https://github.com/ggml-org/llama.cpp)、[deepagents](https://github.com/langchain-ai/deepagents)，以及本地模型 [MiniCPM](https://github.com/OpenBMB/MiniCPM)（OpenBMB）、[GLM-OCR](https://huggingface.co/zai-org/GLM-OCR)（Z.ai）与 [Qwen](https://huggingface.co/Qwen/Qwen4-35B-A3B)，在此致谢。术语许可见 [`LICENSE-3RD-PARTY`](LICENSE-3RD-PARTY)。

<div align="center">

**如果 Mirobody 帮你把健康数据用起来，点一颗 Star，让更多人发现它。**

<a href="https://www.star-history.com/#thetahealth/mirobody&Date">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://api.star-history.com/svg?repos=thetahealth/mirobody&type=Date&theme=dark" />
    <source media="(prefers-color-scheme: light)" srcset="https://api.star-history.com/svg?repos=thetahealth/mirobody&type=Date" />
    <img alt="Star History 曲线" src="https://api.star-history.com/svg?repos=thetahealth/mirobody&type=Date" />
  </picture>
</a>

[文档目录](docs/README.md) · [讨论区](https://github.com/thetahealth/mirobody/discussions) · [路线图](docs/roadmap.md) · [更新日志](CHANGELOG.md) · [安全](SECURITY.md) · [AGENTS.md](AGENTS.md)（均为英文）

Apache 2.0 · © 2026 [Theta Health](https://thetahealth.ai)

</div>

<!-- mcp-name: ai.thetahealth/mirobody -->
