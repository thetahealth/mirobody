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

**[▶ 在线体验](https://chat.mirobody.cn/demo?ref=github-readme&lang=zh-cn)** · **[快速开始](#快速开始用-docker-和一个-api-key)** · **[100% 本地部署](#100-本地部署应用数据和模型)** · **[Theta App](#mirobody-与-theta)** · **[面向机构](#面向机构)**

</div>

<p align="center">
  <img src="docs/images/ask-own-demo.zh-CN.gif" alt="用中文问胆固醇怎么变化：agent 实时显示每一步，把三份用不同写法记录同一项检查的报告画成一条趋势，点开数字下的虚线就能看到读数和它出自的文件" width="880">
</p>
<p align="center"><em>不同医院，不同写法。放进同一条趋势，回看每个数值的来源。</em></p>

## 选一个适合你的入口

| 你想要 | 从这里开始 | 需要什么 |
| --- | --- | --- |
| **在自己机器上运行完整应用，用云端模型**（大多数人从这里开始） | **[Docker + 一个 API Key](#快速开始用-docker-和一个-api-key)** | 带 Compose 的 Docker；一个模型 API Key |
| 什么都不装，在浏览器里体验完整应用 | [GitHub Codespaces](#在-codespaces-体验完整应用) | GitHub 账号；一个模型 API Key |
| 模型也留在自己机器上 | [Docker 100% 本地部署](#100-本地部署应用数据和模型) | 带 Compose 的 Docker；16 GB 内存；无需 API Key |
| 不用 Docker，部署到服务器 | [不用 Docker 运行](#不用-docker-运行) | Debian 13、Ubuntu 24.04 或 26.04；发行版自带的 PostgreSQL；Python 3.12；一个模型 API Key |
| 只统一指标名称和单位，在终端里或在你的 AI agent 里 | [一条命令](#一条命令体验标准化引擎) | uv；不需要模型或 API Key |
| 什么都不部署，直接用自己的记录 | 中国大陆：在微信中搜索「Mirobody」小程序。其他地区：在 [Theta Web](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme&lang=zh-cn) 体验 Mirobody，也可以用 [Theta 移动 App](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme) | 注册账号 |
| 为诊所、保险公司或健康类应用部署 | [Theta 机构版](#面向机构)：私有化部署或标准化 API | [support@thetahealth.ai](mailto:support@thetahealth.ai?subject=Theta%20for%20organizations) |

## 快速开始：用 Docker 和一个 API Key

应用和你的记录运行在自己的机器上，云端模型负责读文档、写回答。安装带 Compose 的 Docker（Windows 请在 WSL 2 终端里执行），然后运行：

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
./deploy.sh
```

1. **填一个 Key。** 打开脚本打印的设置链接，填入 [OpenRouter](https://openrouter.ai/keys)、[OpenAI](https://platform.openai.com/api-keys)、[Gemini](https://aistudio.google.com/apikey)、[Anthropic](https://platform.claude.com/settings/keys)、DeepSeek、DashScope 的 Key，或任何 OpenAI 兼容网关的 Key（报告照片是图片，网关背后的模型要能读图）。Key 经一次真实请求验证通过后才会保存；之后可以在**设置 → 模型**里更换。也可以在首次运行时直接带上 Key，跳过设置页：`OPENROUTER_API_KEY=sk-or-... ./deploy.sh`。
2. **登录并提问。** 打开 `http://localhost:18060`，在「邮箱验证码」标签使用 `you@mirobody.ai`，验证码 `111111`，问**「我的胆固醇有什么变化？」**示例包含 **2,022 条读数**：你自己的档案，以及 `mom@mirobody.ai` 以只读方式共享给你的档案。
3. **加一份报告。** 在「数据」页上传 [`demo/upload/`](demo/) 里的一份合成样例，看它汇入同一条趋势。要放真实记录，请先在全新安装上按[服务器部署设置](https://docs.mirobody.ai/zh/deployment/production)配置好。

`docker compose exec mirobody mirobody doctor` 会列出应用各部分选用的模型，加 `--probe` 会对每个模型发一次真实请求。
手动写进 `.env` 的 Key 要运行 `docker compose up -d` 才生效，`restart` 不会重新读取。
文档和提问会发给你所填 Key 的服务商；名称和单位的标准化在本机完成（[什么留在你的机器上](#什么留在你的机器上)）。

→ [自部署指南](https://docs.mirobody.ai/zh/self-host) · [完整演示](docs/walkthrough.zh-CN.md) · [如何选择模型](docs/model-choice.zh-CN.md)

## 在 Codespaces 体验完整应用

带上你自己的模型 API Key，在浏览器里运行网页应用。GitHub 自动准备环境，你的电脑不需要安装 Docker 或 Python。

[![在 GitHub Codespaces 中打开](https://github.com/codespaces/badge.svg)](https://codespaces.new/thetahealth/mirobody?quickstart=1)

1. **创建 Codespace，** 等待终端中的自动设置完成。应用、Postgres、后台任务和合成示例数据会一起启动。
2. **打开终端打印的设置链接，** 填入你自己的模型 API Key，方法同[快速开始](#快速开始用-docker-和一个-api-key)。应用的转发端口默认仅自己可访问。
3. **登录并提问。** 在「邮箱验证码」标签使用 `you@mirobody.ai`，验证码 `111111`，问**「我的胆固醇有什么变化？」**
4. **上传合成样例。** 在「数据」页上传 [`demo/upload/`](demo/) 里的一份样例，看新报告如何汇入记录；也可以切换到妈妈的档案再问一次。

应用和记录运行在 GitHub 云端，需要模型处理的文档和问题会发送给模型服务商。体验时可使用随仓库提供的合成数据。Codespaces 有[使用额度和计费规则](https://docs.github.com/en/billing/concepts/product-billing/github-codespaces)，模型调用由你选择的服务商计费；体验结束后请停止 Codespace。

## 100% 本地部署：应用、数据和模型

**应用、记录和模型都在自己的机器上运行，无需模型 API Key。** 带 Compose 的 Docker 会启动整套服务和 [llama.cpp](https://github.com/ggml-org/llama.cpp)，由它运行一个小型回答模型和一个文档识别模型：

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
COMPOSE_PROFILES=local-cpu ./deploy.sh
```

建议主机有 16 GB 内存，至少分配 8 GB 给 Docker。不需要显卡；Windows 请在 WSL 2 终端里执行。首次启动需要联网下载容器镜像和模型权重；镜像仓库不可达时的处理方法见[排查说明](docs/quickstart.zh-CN.md#when-it-does-not-come-up)。下载完成后，文档识别、标准化和回答都在本机完成。CPU 回答可能需要几分钟；[Mac、NVIDIA 与 Windows 的配置方法](docs/local-models.zh-CN.md) 介绍了如何使用 GPU。

打开脚本打印的应用链接，本地模型已自动选好。使用上面的示例账号登录、提问，或上传一份样例。[如何选择模型](docs/model-choice.zh-CN.md) 对比了本地模型的不同选项。

<p align="center">
  <img src="docs/images/setup-demo.zh-CN.gif" alt="首次设置页：在 OpenRouter 的 Key 旁边修改模型名；再选择 100% 在本机运行：页面找到 llama.cpp 服务，列出它提供的模型，两个模型都已就绪" width="880">
</p>

聊天计算直接接收查询工具返回的原始数据。
云端模型的代码在应用内以 JavaScript 执行，无需配置；
本地模型在应用能连接 Docker 服务时，在本地容器中用 Python 计算。
[配置与数据流程](docs/python-analysis.zh-CN.md)说明了这两种方式。
查询工具已有的统计视图不依赖计算工具。

→ [本地运行模型](https://docs.mirobody.ai/zh/local-models) · [部署到服务器](https://docs.mirobody.ai/zh/deployment/production)

## 不用 Docker 运行

**不起容器，也不从镜像仓库拉取任何东西。** 在 Debian 或 Ubuntu 上，PostgreSQL 加 pgvector 直接来自发行版自己的仓库，版本随发行版（Ubuntu 24.04 为 16，Debian 13 为 17，Ubuntu 26.04 为 18），应用从检出目录运行。这和 Codespaces 那条路用的是同一套安装：

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
scripts/install_native.sh   # PostgreSQL、pgvector、Python 包、一份 .env
scripts/start_native.sh     # worker 和应用，端口 18060
```

打开脚本打印的链接，用 `you@mirobody.ai`、验证码 `111111` 登录：示例记录已经备好。在打印的设置链接里填一个模型 Key，就能做文档抽取和问答。`install_native.sh` 会用 `sudo` 安装系统包，并为 `postgres` 账号写一条 sudoers 规则，过程中会说明。

`install_native.sh` 里的 `pip install` 走 PyPI。如果 PyPI 在你的网络里也不可达，把镜像地址交给它就行，pip 自己会读这个环境变量：

```bash
PIP_INDEX_URL=https://<镜像站>/simple scripts/install_native.sh
```

本地模型属于 Docker 那条路，所以这条路通过模型服务来回答。其余部分与[什么留在你的机器上](#什么留在你的机器上)里「本地 Docker + 模型 Key」那一列相同：记录存在你刚装好的 PostgreSQL 里，名称到代码的转换从不离开本机。

## 你可以做什么

- **跨医院比较报告。** PDF、手机照片、表格等 23 种文件类型汇入同一份记录，每条读数都能回到它所在的那一页。
- **汇入日常数据。** 导入 Apple Health 导出包，或连接 Garmin、Oura、Whoop。
- **照顾家人。** 邀请家人共享他们自己的档案，或替不登录的长辈代管一份档案。
- **记健康日记。** 一句 `昨晚开始头疼，血压150/95，没发烧` 会变成一条带编码的症状和两条带编码的读数，「没发烧」不会被记成发烧。
- **查询基因数据。** 上传 23andMe、AncestryDNA、WeGene 的原始数据或 VCF，按 rsID、基因或区间查询。用药相关问题只给出 [CPIC](https://cpicpgx.org/) 指南的覆盖情况，不建议调整用药。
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

加入关爱圈本身不会共享任何健康数据。每位成员自己决定，是否允许别人查看或编辑自己的档案。不自行登录的长辈可以先由你代管，本人接管后再决定保留你的哪种权限。[在完整演示中查看](docs/walkthrough.zh-CN.md)。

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
| **② 标准化 Standardize** | `A1c`、`HbA1c`、`糖化血红蛋白` 解析为同一个编码，单位统一到同一标准，全程离线：来源各异、写法杂乱的指标，清晰统一地落进同一张表。无法确定的名称保持未解析。 | [`engine/`](mirobody/engine/) · [`standardize/`](mirobody/standardize/) |
| **③ 智能体 Agent** | 智能体调用工具查这张表来回答，而不是凭模型记忆：看趋势、跨医院和设备比较、画图。每个数字都能追溯到原始文件，可以核对，不必盲信。 | [`agent/`](mirobody/agent/) |

模型负责读取文档和推理；编码和单位来自随包发布的词表，不由模型生成。[一条读数怎样一步步被标准化](docs/site/standardization.zh-CN.md) · [一条读数如何走完整个流程](docs/pipeline.md)（英文）。

## 同一项检查，许多种叫法

2019 年的体检报告写着 *Hemoglobin 13.5 g/dL*，2024 年另一家医院的报告写着 *血红蛋白 135 g/L*。
放在一起，看上去像两项不同的检查，数值还差了十倍；其实是同一项检查、同一个数值。
医学界早就为这个问题建立了通用编码，只是大多数人从没听说过。
Mirobody 正是靠它们，把十年间散落各处的报告连成一条趋势：

| 标准 | 给什么编码 | 在 Mirobody 里 | 维护方 |
| --- | --- | --- | --- |
| [LOINC](https://loinc.org/) | 每一项化验和临床测量 | `Hemoglobin`、`HGB`、`血红蛋白`、`ヘモグロビン` 都对应 `718-7`，即血液中的血红蛋白 | [Regenstrief Institute](https://www.regenstrief.org/)，免费使用 |
| [UCUM](https://ucum.org/) | 计量单位，以及单位之间的换算 | `13.5 g/dL` 和 `135 g/L` 是同一个量，按 UCUM 自己的换算系数换算 | Regenstrief Institute 与 UCUM Organization |
| [ICPC-3](https://icpc-3.info/) | 症状、主诉和就诊原因 | 日记里的 `头疼` 记为 `NS01`，`高血压` 记为 `KD73` | WONCA（世界家庭医生组织） |

这意味着：

- **不同医院的报告能对齐。** 一项检查一个编码，不管各家医院怎么写、用哪种语言，都落在同一条趋势上。
- **换了单位不会变成「突变」。** 数值按标准的换算系数换算，从不靠模型猜。
- **agent 按编码提问，而不是按写法。** 「HbA1c」和「糖化血红蛋白」是同一个问题、同一个答案。
- **你的记录在别处也读得懂。** 使用这些编码的医院和科研系统能读懂同样的数据行；基因型可以导出为 [FHIR](https://hl7.org/fhir/)。
- **认不出的名称保持未解析。** `血脂` 是一个类别，不是一项具体检查，所以不给编码，也不瞎猜。

→ [医学编码简明介绍](https://docs.mirobody.ai/zh/concepts/standards) · [一条读数怎样被标准化](docs/site/standardization.zh-CN.md)

## 一条命令体验标准化引擎

亲自看看这些编码。[安装 uv](https://docs.astral.sh/uv/getting-started/installation/) 后，把这条命令粘贴到终端：

```bash
uvx --python 3.12 mirobody resolve "LDL cholesterol" 血红蛋白 ヘモグロビン "Total Kolesterol" 血脂
```

不用克隆仓库，也不需要 Docker、模型或 API Key。uv 会自动准备 Python 和依赖包，首次运行需要联网下载；之后解析器使用随包词表，离线即可工作。

`血红蛋白` 和 `ヘモグロビン` 都得到 `718-7`。`血脂` 保持未解析，因为它是一个类别，不是一项具体检查。完整应用也使用同一个引擎统一名称和单位。

<p align="center">
  <img src="docs/images/resolve-demo.zh-CN.gif" alt="mirobody resolve：血红蛋白与ヘモグロビン得到同一个 LOINC 编码，宽泛的类别保持未解析" width="880">
</p>

也可以把同一个引擎交给你的 AI agent。在 Claude Code 里运行：

```bash
claude mcp add mirobody -- uvx --python 3.12 mirobody mcp
```

在 Windows 默认的 PowerShell 窗口里，把 `claude` 换成 `claude.cmd`（[原因](docs/quickstart.zh-CN.md#when-it-does-not-come-up)）。

之后，你贴给 agent 的指标名称、读数、单位或症状，它都能在本机标准化，不需要 Key。
读取整份报告还需要 `mirobody[parse]` 和一个模型 Key。
[其他 MCP 客户端](https://docs.mirobody.ai/zh/tools/mcp-integration#通过-stdio-使用本地术语工具)使用同一条命令。

→ [在 Python 或 MCP 中使用引擎](docs/quickstart.zh-CN.md#a--the-library)

## 什么留在你的机器上

应用运行在哪里、模型运行在哪里，可以分别选择。Mirobody 不会上报使用情况。

| | 本地 Docker + 模型 Key | Codespaces + 模型 Key | 100% 在本机运行 |
| --- | --- | --- | --- |
| 应用和存储的记录 | 自己的机器上 | GitHub 云端的 Codespace 中 | 自己的机器上 |
| 需要模型处理的文档和提问 | 发给模型服务商，受其条款约束 | 发给模型服务商，受其条款约束 | 留在本机 |
| 名称到编码、单位到 UCUM（**② 标准化**） | 本机，不联网 | Codespace 内，查随包词表 | 本机，不联网 |
| 模型权重 | 由模型服务商管理 | 由模型服务商管理 | 从 Hugging Face 下载一次 |

命令行解析器也在自己的机器上运行，首次下载完成后不需要模型或网络连接。

只有在你连接设备厂商之后，厂商才会收到相应数据。部署到你无法控制的网络之前，请先阅读 [SECURITY.md](SECURITY.md)（英文），其中列出了服务端会访问的所有地址。

## Mirobody 与 Theta

Mirobody 是开源项目，也是 [Theta](https://www.thetahealth.ai/) 背后的健康数据引擎。Theta 是 Theta Health 推出的个人健康应用，有网页版和移动 App。
两者都为每个人保存一份标准化、可追溯的记录；区别在于由谁来运行，以及附带哪一套指标体系：

| | **Mirobody 开源版** | **Theta** | **Theta 机构版** |
| --- | --- | --- | --- |
| 是什么 | 本仓库：引擎和一个自己运行的网页应用 | 你的 Mirobody，在网页和 Theta 移动 App 里 | 部署在你自己基础设施上的 Theta，或以 API 提供的标准化能力 |
| 谁来运行 | 你自己，在自己的电脑或服务器上 | Theta Health | 你的机构，在自己的云或机房里；API 由 Theta Health 运行 |
| 指标与标准化 | LOINC、UCUM、ICPC-3 的官方发布版本，加上社区逐行审核补充的报告写法 | Theta Health 自建的指标体系：600,000+ 个原始指标名称，映射到 1,000+ 项标准指标，每项都带单位、参考范围和换算规则；另有身体年龄、骨折风险等高阶指标 | 与 Theta 相同的自建指标体系 |
| 专业系统 | — | — | 附带，供你的团队使用 |
| 费用 | 免费，Apache 2.0 | 免费起步；付费 Pro 方案 | 按合作协议 |
| 从这里开始 | [快速开始](#快速开始用-docker-和一个-api-key) | [Theta Web](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme_theta&lang=zh-cn) · [Theta App](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme_theta) | [support@thetahealth.ai](mailto:support@thetahealth.ai?subject=Theta%20for%20organizations) |

Theta 的 App 与 Web 通过内部闭源 Mirobody 能力，提供开源版之外的高阶指标和更广的标准化覆盖。
中国大陆用户可以在微信中搜索「Mirobody」小程序。

### 面向机构

诊所、体检中心、保险公司和健康类应用，如果要为很多人保存健康数据，可以通过两种方式与 Theta Health 合作：

- **Theta 私有化部署。** 整个平台运行在你自己的云或机房里，记录保存在你掌控的基础设施上；附带自建指标体系，以及供团队使用的专业系统。
- **标准化 API。** 把你的系统里已有的指标名称、数值和单位发过来，无论来自哪家化验室、哪种设备、哪种语言，都按 Theta 使用的同一套指标体系返回标准指标，每项统一一个单位。

需求请发邮件到 [support@thetahealth.ai](mailto:support@thetahealth.ai?subject=Theta%20for%20organizations)。开源版对任何人免费，机构也一样。

## 接入你自己的应用和 agent

| 你想要 | 从这里开始 |
| --- | --- |
| 在 Claude Code、Codex、Cursor 或 Gemini CLI 里查询你的记录 | 在运行中的应用里打开**设置 → MCP 链接**（默认 10 天有效），再按[各客户端的一行配置](https://docs.mirobody.ai/zh/tools/mcp-integration) |
| 不运行应用，把离线引擎作为工具交给任意 MCP 客户端 | 通过 stdio 运行 `uvx --python 3.12 mirobody mcp`（[客户端配置](https://docs.mirobody.ai/zh/tools/mcp-integration#通过-stdio-使用本地术语工具)） |
| 在 DeepSeek Harness 里使用 Mirobody | 社区插件 [dsh-plugin-mirobody](https://github.com/zwbao/dsh-plugin-mirobody)（作者 zwbao）：离线引擎和你记录的只读工具，外加一个 Mirobody 标签页 |
| 在自己的代码里解析名称和单位 | `pip install mirobody`：离线、无需 Key，只依赖 numpy（[库的用法](docs/quickstart.zh-CN.md#a--the-library)） |
| 让你的编码 agent 学会这套流程 | `npx skills add thetahealth/mirobody --skill standardize-health-data`（[skills](skills/README.md)） |
| 新增设备 provider 或工具 | 把文件放进 `mirobody/collect/providers/` 或 `mirobody/agent/tools/`（[CONTRIBUTING](CONTRIBUTING.md)） |
| 不部署，先体验应用 | [Mirobody 网页演示](https://chat.mirobody.cn/demo?ref=github-readme&lang=zh-cn)，使用同一套[合成演示文件](demo/README.md) |

通过 MCP，整套服务提供的工具都限定在当前登录者的范围内：四个读取你的记录（读数、用药、基因型、药物基因组），三个解析名称和单位；部署配置了医学资料来源时，另有两个查医学资料的工具。

每次发版，stdio 服务都会以 `ai.thetahealth/mirobody` 发布到官方 MCP Registry。读取这个注册表的目录也会收录它，例如 [mcprush](https://mcprush.com/thetahealth/mirobody-mcp)，以及在沙箱里实际运行它的 [AddonAudit](https://addonaudit.com/addon/ai-thetahealth-mirobody/)。各个目录按自己的节奏同步新版本，安装命令请以本 README 为准。

运行 `pip install mirobody` 后，在 Python 中调用同一个引擎：

```python
from mirobody.engine import resolve, resolve_reading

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
| 按规则从 LOINC 2.83 切出 **63,416 个编码**，指向它们的名称共 **1,023,273 条**，含 LOINC 自带的 21 种语言；索引认不出的报告写法，经审核一行行补充 | [`fhir_loinc_bundle.NOTICE`](mirobody/res/loinc/fhir_loinc_bundle.NOTICE)（英文） · [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) · [一条读数怎样被标准化](docs/site/standardization.zh-CN.md) |
| **345 个 UCUM 单位**，带量纲分析；**902 个设备与实验室指标目录条目** | [标准化详解](docs/standardization.zh-CN.md) · [设备对照表](docs/device-crosswalk.md)（英文） |
| 23andMe、AncestryDNA、WeGene、MyHeritage、FamilyTreeDNA 的导出和 GRCh37/GRCh38 的 VCF，解析出**同样的 13 个位点（12 个基因）**；测试数据是随包附带的 1000 Genomes 公开样本 | [`test_packaged_examples.py`](benchmarks/genomics/test_packaged_examples.py) · [公开基因样本说明](mirobody/testing/genomics/README.md)（英文） |
| 包会说明是哪份词表在回答：`mirobody.BUNDLE_VERSION` 是 `loinc-2.83+2026.10.27-126ecba69782` | `python -c "import mirobody; print(mirobody.BUNDLE_VERSION)"` |
| 公开的健康 agent 评测集：[ESL-Bench](https://huggingface.co/datasets/mirobody/ESL-Bench)、[MedHall-Bench](https://huggingface.co/datasets/mirobody/MedHall-Bench)、[MedHarm-Bench](https://huggingface.co/datasets/mirobody/MedHarm-Bench) | [`mirobody-eval`](https://github.com/thetahealth/mirobody-eval) · [`benchmarks/`](benchmarks/README.md)（英文） |

## 参与贡献

最有价值的贡献，是找出解析器答错的术语。运行 `mirobody resolve "<术语>"`，结果错误或为空时，[提交 issue](https://github.com/thetahealth/mirobody/issues/new?template=wrong-term.yml)，或附上测试用例直接提交修复。词表就是这样扩展到新语言的：俄文的检验项目和爱沙尼亚文的维生素写法来自 [#88](https://github.com/thetahealth/mirobody/pull/88)，土耳其文化验单的写法来自 [#140](https://github.com/thetahealth/mirobody/pull/140)，每个术语都只是 [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) 里的一行，加一个测试用例。环境搭建和检查命令见 [CONTRIBUTING.md](CONTRIBUTING.md)（英文）。

想写文章或发帖介绍 Mirobody？[`docs/images`](./docs/images/README.zh-CN.md) 里的动图、示意图和截图随仓库以 Apache-2.0 提供，可以直接使用；索引页写明了每个文件展示的内容。

本项目基于 [HL7 FHIR](https://hl7.org/fhir/)、[Regenstrief Institute](https://www.regenstrief.org/) 的 [LOINC](https://loinc.org/)、[UCUM](https://ucum.org/)、[ICPC-3](https://icpc-3.info/)（WONCA）、[CPIC](https://cpicpgx.org/)、[llama.cpp](https://github.com/ggml-org/llama.cpp) 与 [deepagents](https://github.com/langchain-ai/deepagents)，在此致谢。术语许可见 [`LICENSE-3RD-PARTY`](LICENSE-3RD-PARTY)。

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
