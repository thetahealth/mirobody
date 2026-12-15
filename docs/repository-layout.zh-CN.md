# 仓库结构

**[English](repository-layout.md)** · **中文**

三个阶段（① 收集 Collect、② 标准化 Standardize、③ 智能体 Agent）各自住在哪里，以及这套代码出货的两种形态。1.4.1 从 README 挪到这里，README 只留一行地图。

```
mirobody/
├── kernel/        各阶段共用、只靠 numpy 就够的代码：
│                  词表：resolver · units/ · lexical · zh_fold · value_scale · bundle；
│                  健康数据「是什么意思」，全是纯函数：metrics · series · local_day ·
│                  quality · overlay · meds · query · tools · ops · connect · sink ·
│                  events · evidence · memory · decoders/；
│                  共用的基础件：req_ctx · tasks · plugin_dirs · i18n · file_types ·
│                  coerce · llm_output
├── res/           随包发布的 LOINC 词表、res/catalog/metrics.tsv
├── kernel/infra/  需要 numpy 之外依赖的共用代码：config/ · db · llm/ · http · sse ·
│                  net · prompts · render · log。它不导入任何阶段，也只有各阶段导入它，
│                  所以只装 numpy 的安装不会加载它
├── collect/       ① 收集 Collect          provider、文件解析、落库、读取（Postgres）
├── standardize/   ② 标准化 Standardize    纯函数缝（fold · parse · series · code · names ·
│                  observation · devices）、指标目录、aggregate/、derive/
├── agent/         ③ 智能体 Agent          models/ filesystem/ wire/ middleware/ tools/ chat/
├── documents/     文件变成文本，按类型分：PDF 文本层、只对扫描件做 OCR、Office、纯文本；
│                  文本再变成读数：parse_file()   [parse]
├── mcp/           MCP 服务端
├── server/        HTTP 应用：路由、鉴权、中间件、构建好的网页前端
├── user/          身份与关爱圈：谁可以读谁的记录
└── schema/        DDL，开发环境启动时重放

benchmarks/        公开的基准套件 + resolver 打分工具
demo/              关爱圈演示数据                          检出会带这几个
examples/          可运行的库/parse/MCP/agent 示例          目录，pip
frontend/          自带的前端                              install 不会
scripts/           构建、打包与发版闸门脚本
```

`kernel/` 和 `res/` 就是**库**的全部：只依赖 numpy，两个包。

**两种形态，诉求正好相反。** 发到 PyPI 的那个是一个**库**，小到没人需要为它操心：
`pip install mirobody` 装下来是 **2 个包、67 MB**，即上面的 `kernel/` 和 `res/`，外加 numpy。`[parse]` 补上文件读取，`[agent]` 把 agent 框架当库用；`[app]`
是全部，而唯一会装它的是 `requirements.txt`，因为 Docker 那条路是 `git clone && ./deploy.sh`，从来不是 pip install。

**这些边界是机器守的，不是写在文档里的。** 六条 import-linter 契约压着分层：库这一层除了 numpy 什么都不 import，engine 永远不 import agent 层，`collect` 和 `standardize` 各自只有一个入口，`lint-imports` 不过就构建失败。另一道闸门 `scripts/check_wheel_data.py` 负责把词表构建流程和 v2
语义管线（19,000 行，装了包的人一行也跑不了）挡在产物外面。

→ [架构](https://docs.mirobody.ai/zh/concepts/architecture/) ·
[CONTRIBUTING.md](../CONTRIBUTING.md)
