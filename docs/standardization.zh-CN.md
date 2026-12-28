# 标准化详解

**[English](standardization.md)** · **中文**

README 里 **② 标准化 Standardize** 那一阶段的长版本：报告上印的一行读数，
怎样一步步、一个模块一个模块地变成有编码、可比较的读数；随包发布的词表到底是什么、
它刻意不做什么、切自哪个 LOINC 版本。面向读者的简版是 [site/standardization.zh-CN.md](site/standardization.zh-CN.md)。词表相关的数字出自 `res/loinc/fhir_loinc_bundle.NOTICE`，由词表版本戳守着。

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/collect-standardize-agent-dark.zh-CN.svg">
  <source media="(prefers-color-scheme: light)" srcset="images/collect-standardize-agent.zh-CN.svg">
  <img src="images/collect-standardize-agent.zh-CN.svg" alt="收集、标准化、智能体：三个阶段，从左到右" width="920">
</picture>
</p>

## 从报告上的一行，到一条可比较的读数

不管从哪里来，每条读数都经过同一个写入口 `collect/observations.py`（`ingest()`），
在一个事务里完成。它调用的各步在 `mirobody/standardize/` 和 `mirobody/kernel/` 里，不碰数据库、时钟和模型，所以同样的输入在任何机器上得到同样的编码。
下面用同一项检查的三份报告做例子：`LDL-C 2.48 mmol/L`、`低密度脂蛋白胆固醇 96 mg/dL`、
`LDL Cholesterol 101 mg/dL`。

### 0. 读数从哪里来

| 来源 | 模块 | 哪里用到模型 |
| --- | --- | --- |
| 化验单、照片、表格 | `collect/files/services/indicator_extractor.py`：`table_indicators.py` 的表格规则先读所有像读数的行（按表头文字对列，从不按位置）；规则读不了的才交给模型。`indicator_store.py` 把读到的行交给 `ingest()` | 读页面。提示词（`prompts/file_indicator_extract.py`）要求名称照报告原样抄、不翻译，因为第 5 步就拿它去查。从不让模型给编码 |
| 穿戴设备、Apple Health | `kernel/decoders/` 把每个厂商字段换成 `kernel/metrics.py` 规定的存储单位；从厂商数据到入库、再到按天汇总和选源的完整路线，见 [pipeline.md](pipeline.md) 第 1–8 段（英文） | 不用 |
| 健康日记里的一句话 | `collect/sentence.py` 把 `头疼，血压150/95` 拆成一条主诉和两条读数；`头晕嗜睡` 整体编不上码、两半各自编得上时，拆成两条主诉；每一段都必须引用原句，否定、假设和说别人的话都不写入 | 拆句和判断类型。编码来自第 5 步 |
| HTTP API | 按报告原样传名称、数值和单位 | 不用 |

### 1. 原样保留（`observations.prepare`）

`name_text`、`value_text`、`unit_text`、`ref_text`、`flag_text` 按原样存。推导出的列都放在旁边，
不替换原文。`th_observation` 只追加不修改：更正是新写一行，指向被更正的那一行。

### 2. 折叠名称（`standardize/fold.py`，`name_key`）

NFKC、统一大小写、拉丁词之间留一个空格、汉字旁不留空格、去掉末尾标点：
`白细胞 计数` → `白细胞计数`，`ＨＤＬ－Ｃ` → `hdl-c`。它不翻译、不去标本词、不展开缩写，
这些都算编码决定，另行记录。所有写入和读取都用这一个函数：多一个差一条规则的折叠，
同一个序列就会被拆成两条。

### 3. 判断数值类型（`standardize/parse.py`，`parse_value`）

数值分为 `quantity`（一定带数字）、`ordinal`（`++`）、`nominal`（`阴性`）、`narrative` 和 `absent`。比较符单独存（`<0.5` 记为 0.5 和 `<`），单位由 `mirobody.kernel.units` 规范成 UCUM，
写在数值格里的单位也算报告印的单位。`120/80` 仍是 narrative：它是两条读数，应由抽取拆开，
不能当成一个 120。

### 4. 拦下不可能的值（`kernel/quality.py`）

`time_gate` 拒收没有开始时间、结束早于开始、时间跨度长得不合理、或者比现在晚一天以上的读数；
`value_gate` 拒收非有限数，以及超出 0–100 的百分比。被拒的读数在 `Report` 里按原因计数。
不补默认值：没有时间就是没有时间，绝不记成今天。

### 5. 编码（`standardize/code.py`，`code`）

`observations.coding_for` 按类型选词表：主诉和诊断走 ICPC-3（`standardize/icpc3.py`），
笔记从不编码，测量交给 `code()`，按这个先后顺序决定：

1. **已确认的别名**（`th_coding_alias`），本人的优先于全局的。别名定下是哪项检查；
   报告印的单位仍可以在这项检查的质量浓度和摩尔浓度编码之间切换。
2. **设备目录**，只用于设备批次。目录里的厂商字段名是普通词（那里的 `cholesterol` 指饮食摄入），
   所以用户自己输入的名称从不查它。
3. **由所在栏目标题限定的名称**（`standardize/panels.py`，词条在 `res/loinc/panel_terms.tsv`）。
   印在 `心电图` 或 `ECG` 栏目下的 `HR`、`RV5`、`SV1` 是心率和两个导联的波幅；眼科生物测量仪印在
   `角膜曲率` 或 `Keratometry` 下的 `K1`、`K2`、`ΔD` 是标题所指那只眼的角膜屈光力和散光（标题没指明单眼时需要人确认）；
   没有这样的标题就交给下一步，
   因为单看缩写谁也不该猜。标题是这一行的 `panel_text`，由文件提取按这一行所在的栏目填写。
   报告印的单位照解析器检查自己答案的方式核对：`RV5 18 mm` 需要人确认。
4. **词法解析器** `kernel.resolver.resolve_reading`，只接受 `lexical` 方法给出的结果。

解析器内部（`kernel/resolver.py`）：

- **有意不答的词拒绝编码，并说明原因。** `resolver_overrides.tsv` 里目标以 `!` 开头的词直接拒绝，目标就是拒绝的 `reason_kind`：`!category`（`血脂`、`lipid panel`）、`!condition`（`发烧`）、`!ambiguous`（没有尿检标题的 `KET`）、`!uncoded`（`BMR`）、`!not_reading`（`姓名`、`单位`、`Specimen ID`、超声仪的 `FR`）。所有表面变体都要检查，`lipid_panel` 绕不过去。上传路径会丢掉名称为 `!not_reading` 的行，两条路径用的是同一张表。
- **关于别人的编码不算答案。** 名称落到某人的姓名、地址、电话或链接（PROPERTY 为 `Pn`、`Addr`、`Tele`、`EmailAddr`、`URI`），落到房间、社区空气或医护人员（SYSTEM 为 `Room`、`^Community`、`Provider`），或落到哪台设备做的测量（设备类 SYSTEM 且 PROPERTY 为 `Type` 或 `ID`），都按 `not_reading` 拒绝，原编码保留在 `rejected_code`。`Name` 曾落到 19132-0 *Mother's name*。和表里列出的名称不同，上传时这类行会保留、只是不编码：读错的检验名也可能落到这里。
- **候选键，越具体越先试。** 先查别名表，再查索引：`resolver_overrides.tsv`、
  `aliases_src/zh_curated.tsv` 和 `zh.tsv` 是「这个词就是这个概念」的明确陈述，
  而索引命中只是所有表面字符串相同的 LOINC 行。然后试表面变体（全角、各种横线、
  `snake_case`，见 `lexical.surface_variants`）。末尾的缩写只在它重复主体时才去掉（`总胆固醇 TC`）；它补充了标本或限定时保留（`Protein CSF`、`Glucose OGTT`、`胆固醇 HDL`），这几个词因此解析不出，而不是悄悄答成去掉限定词后那项检查的编码。
  量词（`计数`、`count`）最后才去，所以只会把「查不到」变成「查到」；表示比例的词（细胞名后的 `比率`、`百分率`）在这之前先改写成 `百分比`。
- **报告印在名称前后的字样，先去掉再查。** `尿酸(UA)测定`、`γ-谷氨酰基转移酶*` 是名称后面跟了「测定」或异常标记；`★凝血酶时间`、`24.血小板压积` 前面是标记或行号。查词表之前先去掉开头的标记和行号，以及末尾的 `测定`、`检测`、`*`、`↑`、`↓`，再按主体名称解析，类别拒绝和下面这条规则照样适用（`lexical.strip_report_marks`）。「检测」同时是泛指「检查」的词，栏目标题和指标都会带它（`心血管检测`、`实验室检测`），所以以它结尾的名称只有两种情况会给码：剩下的是名称加它自己的缩写且两半一致（`尿酸(UA)检测`、`钾K检测`），或者词表里有一行写的就是整个印出来的名称（`肌酐检测`）。`定性`、`定量` 从不去掉：它们说的是哪一项检查。
- **名称写明了采样时点，就按「指标 + 时点」解析。** LOINC 把空腹、餐后、激发试验的各个抽血点、药物谷浓度和峰浓度写在 `COMPONENT` 里（`insulin^post CFst`、`glucose^2H post XXX challenge`），所以以前只有整串写进词表的写法才解析得出：`空腹血糖` 靠三十来行别名能解析，`空腹C肽` 不能。现在 `lexical.split_timing` 读出时点（`空腹`、`餐后2小时`、`(120min)`、`2 hour`、`谷浓度`、`trough`），指标单独解析，答案取它在该时点的兄弟编码：刻度和时间相同，性质优先相同，静脉采血的几种标本可以互相替代；谷浓度、峰浓度本身就是血药浓度，任何浓度性质都可以。找不到兄弟编码就以 `reason_kind: timing` 拒绝，绝不退回不带时点的编码，`胰岛素(120min)` 以前就是这样落进普通胰岛素序列的。为这个写法单独写的别名行优先；`test_engine_coverage_timing.py` 检查规则不会给这些写法答出别的编码。
- **`名称(缩写)` 两半必须一致。** 两半分别解析。同一项检查：用主体（`空腹血糖(GLU)` → 1558-6）。
  两项不同的检查：拒绝，并写明两个编码，留给人选（`血糖(HbA1c)` 分别是 2339-0 和 4548-4）。
  元素名后面跟它的化学符号（`钾K`、`钠Na`）算两半一致；符号单独出现不解析，单独一个 `K` 不给码。
  `IgG`、`IgM`、`IgE` 单独出现时指总免疫球蛋白，在拆分后的名称中表示抗体类别。`H. pylori (IgG)` 可以解析为指定抗体，`IgG (Toxoplasma)` 仍不编码。
- **在候选里挑一个**（`_pick`）：参考 LOINC 的 `COMMON_TEST_RANK`，普通血清、血浆、全血优先于脐血、毛细血管血，`COMPONENT` 完全一致的优先，但不能把人身上的测量换成器官或设备的测量（`weight` 不能变成结石重量）。
- **由读数挑具体编码**（`variant_for_reading`）。LOINC 把 PROPERTY 和 SCALE 写进了编码，
  所以单位所属的性质族、数值的类型，决定选同一 `COMPONENT`、同一标本下的哪个兄弟编码，
  没有方法限定的优先。结果有这几种：

| 结果 | 例子 | 编码 |
| --- | --- | --- |
| `agreed` | `LDL Cholesterol 101 mg/dL` | 13457-7，和名称给出的一致 |
| `switched` | `LDL-C 2.48 mmol/L` | 22748-8（摩尔）；只看名称是 13457-7 |
| `switched` | `尿糖 阴性` | 2349-9（定性，`Ord`）；只看名称是 2350-7（`Qn`） |
| `unit-unrecognized` | `glucose 5.6 mmol/xyz` | 用名称给出的编码，并标明单位不认识 |
| `axis-conflict` | `albumin 30 mg/24h` | 不编码：这个单位只在尿液里对得上白蛋白，单位只能选性质，不能换标本 |

**报告上的一行会怎样变，每一类变化允许改什么。** 每条规则只针对一类变化，类别决定这条规则能做什么。
只是**写法**不同的，折叠掉。说明**测的是什么**的词（标本、采样时点、计量词、定性定量）会限制可选的编码。
单位也一样，多分一层：同一个单位的不同写法，修正写法；同一量纲的不同单位，换算数值；另一种性质的单位，换成另一个编码。

| 类别 | 印出来的样子 | 规则能做什么 | 在哪里 |
| --- | --- | --- | --- |
| 印刷噪声 | `游离甲状 腺素`、`★凝血酶时间`、`24.血小板压积`、`尿酸(UA)测定*` | 去掉；名称本身不变 | `lexical.join_cjk_spaces`、`strip_report_marks` |
| 字形与字母 | `白細胞`、`ＨＤＬ－Ｃ`、`a-淀粉酶` | 折叠成索引用的字形（繁转简、全角转半角、中文字前的拉丁 a/b/r 读作 α/β/γ） | `lexical.surface_variants`、`latin_greek_head` |
| 计量词 | `中性粒细胞比率`、`单核细胞百分率`、`淋巴细胞数目` | 表示比例的词改写成 `百分比`，没有单位也答比例编码；表示计数的词去掉，由单位选计数编码 | `lexical.measure_synonyms`、`measure_stems` |
| 计量后缀 | `Hemoglobin level`、`Serum creatinine concentration` | 原名称未匹配时，去掉后缀重试，保留重试所得的拒绝结果。`concentration` 要求编码的性质为浓度，识别出的标本前缀也必须与编码一致 | `lexical.split_measure_ending`、`OfflineResolver._resolve_name` |
| 标本词 | `血清促甲状腺激素`、`尿肌酐`、`serum glucose` | 先答出指标，再只保留这个标本下的编码，必要时换到同指标在该标本下的兄弟编码；该标本下没有编码，这条规则就不给答案 | `lexical.split_specimen_prefix`、`OfflineResolver._resolve_specimen_prefix` |
| 逗号后的标本 | `Creatinine, Serum`、`Glucose, Plasma`、`Creatinine, Blood level` | 编码必须对应印出的标本，后面接 `level` 或 `concentration` 也一样。可采用与标本一致的完整名称编码，或同一指标在该标本下的兄弟编码 | `lexical.split_specimen_suffix`、`OfflineResolver._resolve_specimen_suffix` |
| 采样时点 | `空腹C肽`、`胰岛素(120min)` | 取指标在该时点的兄弟编码，否则拒绝 | `lexical.split_timing` |
| 定性定量 | `定性`、`定量` | 从不去掉；由数值类型和量表关卡决定 | `code()` |
| 名称加缩写 | `空腹血糖(GLU)`、`癌胚抗原CEA` | 两半一致才作答 | `_resolve_seam` |
| 词表缺口 | `癌胚抗原`、`胆碱脂酶`、`大型血小板比率` | 每个写法一行经审核的别名，目标写编码自己的长名 | `resolver_overrides.tsv` |
| 只能看上下文 | `比重`、`HR` | 只在说明它是什么的栏目标题下作答 | `panel_terms.tsv` |
| 单位写法 | `mmol/1`、`mlU/ml`、`X10^9/L`、`S`、`/LP` | 修正成词表认识的单位，修正后能解析才采用 | `units.normalize_unit`、`kernel/units/tokens.py` |
| 同量纲的另一个单位 | `mg/dL` 与 `g/L` | 换算数值，编码不变 | `units.convert` |
| 另一种性质的单位 | `mmol/L` 与 `mg/dL`、`%` 与 `10^9/L` | 换成兄弟编码；数值只能借分子量换算（#382） | `variant_for_reading` |

在 MedRepBench 中文化验单的 3,972 个不同行（6,099 条读数）上实测：印刷噪声、字母、计量词、标本词四类规则加上词表别名，
把能编码的读数从 53.8% 提到 59.8%；单位写法修正把能识别的单位从 86.2% 提到 90.7%。在 7,354 例解析基准上，只有两个答案变了，都变成了期望的编码。

回到 `code()`，还有两道关：数字不会被归到定性编码下；一项按单位区分编码的检查，
没有可用单位的数字不会被编码（`FPG 4.76` 要等 mg/dL 或 mmol/L）。

每条读数最后只有一个结果，写进 `th_coding_current`、`th_coding_history` 和 `th_coding_decision`，存在原始行旁边：

| 结果 | 记录了什么 |
| --- | --- |
| `coded` | 编码、所属序列、词表版本、规则，以及佐证（`name`、`property`、`scale`、`alias`） |
| `needs-input` | `engine:no-match`、`name:ambiguous`、`side:unstated`、`unit:conflict`、`value:conflict`（数值与编码矛盾：培养或检出结果，编码却是过敏原抗体）、`unit:missing`、`unit:unrecognized`、`scale:<类型>-vs-<量表>` |
| `refused` | `engine:refused`（类别名称，或不是本人读数的名称）、`engine:uncoded`（LOINC 没有编码的真实检测，例如 `HPV 81`）、`alias:not-standard`、笔记 |

`decision_id` 是折叠后的名称、单位、数值类型、词表版本和规则的哈希：折叠结果相同的读数共用一个决定，
换新词表后的重新编码，就是在冻结的抽取结果上重放一遍 `code()`。

不连数据库时，库函数给出同样的决定，形式是 FHIR R4 Observation：报告原名留在 `code.text`，
只有解析器给出编码时才有 `coding`，扩展里记着编码是怎么得来的（`standardize/observation.py`，`standardize_reading("LDL-C", "2.48", "mmol/L")`）：

```json
{
  "resourceType": "Observation",
  "status": "final",
  "code": {
    "text": "LDL-C",
    "coding": [{"system": "http://loinc.org", "code": "22748-8",
                "display": "Cholesterol in LDL [Moles/volume] in Serum or Plasma"}]
  },
  "valueQuantity": {"value": 2.48, "unit": "mmol/L",
                    "system": "http://unitsofmeasure.org", "code": "mmol/L"},
  "extension": [{
    "url": "https://mirobody.ai/fhir/StructureDefinition/coding-decision",
    "extension": [
      {"url": "method", "valueString": "lexical"},
      {"url": "evidence", "valueString": "name"},
      {"url": "evidence", "valueString": "property"},
      {"url": "evidence", "valueString": "scale"},
      {"url": "property", "valueString": "SCnc"},
      {"url": "scale", "valueString": "Qn"},
      {"url": "system", "valueString": "Ser/Plas"},
      {"url": "unitRecognized", "valueBoolean": true},
      {"url": "bundle", "valueString": "loinc-2.83+2026.12.15-ec3372e434ed"},
      {"url": "rejectedCode", "valueString": "13457-7"},
      {"url": "rejectedReason", "valueString": "the name alone gives 13457-7 (MCnc/Qn)"}
    ]
  }]
}
```

没有编码的读数会写明原因。`reasonKind` 是给程序判断用的词：`category`（请改问单项检查）、
`condition`（症状或诊断，用 ICPC-3 编码）、`ambiguous`（由单位或报告分区决定）、
`uncoded`（LOINC 没有对应编码）、`timing`（该时点没有编码）、`not_reading`（表头、编号、仪器设置或室内空气，不是本人的测量）、`unit_conflict`、
`side`（左右各有编码而没印哪一侧）、`unknown`（应上报的写法）。原因的句子在有编码被放弃时写在 `rejectedReason`，否则写在 `reason`：
`血脂` 是「a category or several tests in one name」（一个类别或一个名称里有几项检查），
查不到的写法是「not in the lexical index」（词表里没有）。`resolve_indicator`
对每个未解析的名称也给出这两项，字段名是 `reason_kind` 和 `reason`。

### 6. 归入序列（`standardize/series.py`，`units.canonicalize`）

一个 LOINC 编码比「能画在一条线上」的范围更窄，所以序列键折叠了两条轴：

    series_id = loinc:COMPONENT|SYSTEM|TIME|SCALE|dim(PROPERTY)

METHOD 合并，质量浓度和摩尔浓度折叠成同一个量纲，这和 LOINC 自己的分组（LG55-6、LG100-4）
是同一条规则。22748-8 和 13457-7 都是 `loinc:cholesterol.in ldl|Ser/Plas|Pt|Qn|QCnc`。
数值通过存在原值旁边的一对规范值对齐，摩尔质量按 LOINC 编码取：2.48 mmol/L 是 0.00248 mol/L，
96 mg/dL 是 0.002483 mol/L，101 mg/dL 是 0.002612 mol/L。没编码的读数也有序列，
`local:<name_key>|<单位>`，不会和别的名称合并。

### 7. 读出来（`collect/query.py`）

目录列的是序列，不是报告上的原名。每个视图都用**一个单位**回答一条序列：这个人的报告给这项最常印的单位，
次数相同取较新的，写法照报告（`bpm`，不是 `/min`）。印成别的单位的读数经规范值换算过来，参考范围一起换，
编码也换成它现在这个单位对应的那个：在按 mmol/L 读的序列里，212 mg/dL、`<200` 就是 5.48 mmol/L、`<5.17`，编码 14647-2。
统计、分桶、趋势和区间计数都读这一个数。报告原值放在 `printed` 里，只在显示出处的地方出现
（抽屉的来源列、图表浮窗、导出），从不进模型读到的内容。单位换算不了的读数（白蛋白的 g/L 和 umol/L，
没有摩尔质量；同一种酶一份报告印 IU/L、另一份印 U/L，国际单位在 UCUM 里是任意单位）保留自己的单位，
标为 `unit_differs`，不进任何统计。
回答会引用它所依据的行（[answers.md](answers.md)（英文），`kernel/citations.py`）。

已编码的行用 LOINC 的英文长名命名，即 `indicator` 字段，调用方也按它选取。这个名字是给系统用的键，不是给人读的：
`Hemoglobin [Mass/volume] in Blood`。所以每个已编码的行还会按请求语言（`X-Language` 或 `Accept-Language`），
从 `standardize/names.py` 多拿到两个字段：`label` 是给人看的名字；目录行另有 `facets`，逐轴说明这个码测的是什么：
标本、性质，码里有的话再加时间或方法。血红蛋白在中文请求里是 `血红蛋白`，
附 `{"specimen": "全血", "property": "质量浓度"}`；在英文请求里是 `Hemoglobin, Blood`，
附 `{"specimen": "Blood", "property": "Mass Concentration"}`。这些分轴信息就是 LOINC 自己的组成部分，
和长名说的是同一件事，只是没有方括号；占位的轴（时点、未指定标本）不列出。

中文 `label` 的来源依次是：LOINC 标为常用的 17,505 个码的中文译名（低密度脂蛋白胆固醇、凝血酶原时间（PT）、尿隐血）；
同一序列、同一方法下已有译名的兄弟码（中文报告用 mmol/L 时，空腹血糖编到 14771-0，这个码在 LOINC 里没有常用度排名，
它的 mg/dL 兄弟码叫"空腹血糖"，它也就叫"空腹血糖"）；指标目录里的中文标签（仅当目录对该序列只有一种叫法时）；
与已翻译的码共用的中文消费者名（LOINC 让很多码共用一个消费者名：`Albumin, Urine` 译为"白蛋白，尿液"）；
最后是复核过的中文成分名，限定词放进括号（心率（静息））。其他语言的请求拿到 LOINC 的英文 ConsumerName，原样不改；
没有消费者名的码（LOINC 没给生命体征定消费者名）不加 `label`，它的长名本来就好读。
未编码的行保持报告原名，两个字段都不加。记录（`GET /api/v1/journal`，以及写入记录的几个 `POST` 的返回）里编到 LOINC 的条目，
也带同样的 `label`。编到 ICPC-3 的条目在任何语言下都不加 `label`，保留 WONCA 的英文首选术语：
ICPC-3 没有可用的中文版，它的 CC BY-ND 许可也不允许我们自己翻译（`res/icpc3/icpc3.NOTICE`）。LOINC 官方中文版只翻译了组成部分，所以我们逐个复核了组成部分，
并补上了它留空的两列名称；翻译好的中文长名提交给 LOINC，不在界面上显示。中文名不入库：译名改进后，过去的读数也随之更新。
按 LOINC 许可第 12 条，LOINC 的译文归 Regenstrief 所有，并要提交给他们（`res/loinc/zh_CN.NOTICE`、
`standardize_build/loinc_names.py --submission`）。

### 8. 改主意

`observations.confirm_alias`（接口是 `POST /api/v1/health-indicators/confirm-code`，
见 [file-processing.md](file-processing.md)（英文））记下一个报告名称的含义，并重新编码所有带这个名称的行。
升级后运行 `mirobody recode`，会对已存的读数重放第 5 步。无论哪种，原始行都不改，
历史表记下旧编码和原因。

## 这一层提供什么

这里说的标准化不是一张查找表，而是一套完整的术语归一系统：

- **65,841 个码**，由一条规则一趟从 LOINC 2.83 切出：实验室与临床观察，
  叙述与文档量表丢掉，面板只留化验子类和生命体征子类。
  **1,059,621 条折叠过的称谓**指向它们，来自组分、长名与短名、相关名、显示名和大众名，以及发行版自带的 21 份语言变体（`res/loinc/fhir_loinc_bundle.NOTICE`）。
- **英文为主，中文在旁。** 22,578 条中文别名，加上本项目自己人工收录的那些，
  排在索引前面，所以 `hemoglobin`、`血红蛋白`、`血紅素` 都落在 LOINC 718-7 上。
  其他语言走 LOINC 自己发布的那 21 份语言变体（它们本来就是别名索引的输入），
  而不是我们自己的文件：日文那份是 UMLS 派生的，
  另外五份机器派生的（de·es·fr·ko·ru）追溯不到它们声称的语言变体。
  两者都已删除，见 `LICENSE-3RD-PARTY`。
- **繁體中文 是两个问题，也就当两个问题处理。** 字形折叠是机械的（随包发布一张 3,336 字的 zh-Hant → zh-Hans 对照表）；用词不是：台湾的习惯用词不一样，`血紅素`
  折叠过去会撞上 HbA1c 的码。这类词按繁体写法单独收录，而人工收录的那一行永远压过折叠的结果。
- **主诉和诊断落在 ICPC-3 上。** `resolve_symptom("头疼")` 得到 `NS01`，
  `resolve_condition("高血压")` 得到 `KD73`：ICPC-3 的 S、D 两个组件共 1,218 个码原样随包，
  英文、中文、日语、俄语说法是我们自己写的别名（繁體中文走同一套字形折叠，台湾用词如「氣喘」按繁体原文单独收录）。
  两套索引分开，主诉不会落到诊断上；拿不准就弃答并给原因，不猜。
  在 200 条真实问诊里的中英文主诉上测过，金标准由三个互相独立的模型标注（三种不同的模型，看不到解析器）：
  可计分的 142 条症状里没有一个错码，编上码的约五分之一，其余弃答。日语和俄语的说法是新加的，还没有做过同样的测评。
- **单位**按 346 个 UCUM 单位归一到 60 个 PROPERTY 家族，带量纲分析，
  有一座按 LOINC 码索引的摩尔质量桥，并且对 `%` 和 `10*9/L` 这种情况明确拒绝混算。
  单位按 UCUM 的写法来读：花括号注记（`{ratio}`、`mg/g{creat}` 里的 `{creat}`）就是单位 1，
  `mg/(24.h)` 是每 24 小时的质量，`[IU]` 这类任意单位只能和自己换算，不能换成酶活性单位 `U` 或 katal。
  902 个设备与实验室指标目录条目。
- **这里全是词法的，弃答是我们要守住的天花板。** 词表不认识的词返回 `unresolved`，
  不返回最近邻。1.4.x 在旁边挂过一层默认关闭的余弦召回，1.5.0 把它删了。它**不会弃答**：碰到从没见过的词，会用「答对了」的那种置信度把最近邻交给你——在 LOINC
  矩阵上实测，胡话能拿 0.78，而真实的指标名低到 0.56，两个区间重叠，没有阈值能把它们分开。它也从来没跑起来过：矩阵是 108,248 行 × 1024 维、只对某一对（供应商，
  模型）有效，而且从未发布，所以 `get_index()` 在 wheel 安装态和源码树里**都返回 None**（两边都实测过）。一个没人能打开的开关，挡在一个我们本来也不敢信的答案前面。
  想要更高的召回，诚实的杠杆是在 `res/loinc/resolver_overrides.tsv` 里加一行人工词条。
- **我们量这个说法，而不是断言它。**
  [`test_engine_coverage.py`](../mirobody/tests/test_engine_coverage.py) 拿常规体检会出现的那些套餐去考离线解析器，词按报告上真正的印法写，覆盖英文、简体中文、
  繁體中文、日本語、俄文、爱沙尼亚文和土耳其文，外加平台 API 教给我们的那套穿戴设备词汇。
  **今天是 803/803；刚写出来那天是 32/94。**
  它判的是**临床**正确：把 `血红蛋白` 答成 HbA1c 的码算错，`血脂` 则必须解析不出结果。

```bash
pytest mirobody/tests/test_engine_coverage.py -s   # 离线，大约一秒
```

### 运行时不做向量检索

`mirobody.kernel.bundle` 把词表开放给构建期工具，你愿意的话可以用自己的模型把 LOINC 各行做成向量、
建一个自己的召回索引，但 `resolve()` 和应用都不读它。问到某人自己的读数时走 `query_health_indicators`：对这个人自己的序列（报告上印的名字，以及写入时存在每条读数旁的 LOINC 显示名和编码）做词法排序，找不到再退回离线解析器给出的编码。整条路径都不需要 embedding 供应商。

### 切的是哪个 LOINC，覆盖了什么，没覆盖什么

随包发布的词表切自 **LOINC 2.83**，而且这件事由包在运行时自己说，不是写在一句会过期的注释里：

```python
>>> import mirobody; mirobody.BUNDLE_VERSION
'loinc-2.83+2026.12.15-ec3372e434ed'
```

发行版本、切分日期，加一份对词表自身成员算出来的摘要，于是「构建期用的词表」和「运行时 `pip` 钉住的那个」可以被断言为同一份语料，而光看包版本号你永远不知道这一点。[LOINC 的许可](https://loinc.org/license/)要求每一份拷贝都带版本号；
`res/loinc/fhir_loinc_bundle.NOTICE` 带了，`scripts/stamp_bundle_version.py --check`
负责让这个戳保持诚实。

**这一刀切下了什么。** 2.83 的 99,737 个 ACTIVE 码里留 65,841 个，按规则切而不是手挑（`standardize_build/loinc_cut.py`），每个码只问一件事：它能不能承载关于一个人的一条结果。CLASSTYPE 是实验室或临床；从来不承载读数的 CLASS 族丢掉（问卷、文档、行政）；眼科、产科、听力、细胞标志物、影像、新生儿、遗传、消化与标本这几族只留取值的码（不留医嘱、日期、配镜处方、标本手续与质量标记、仪器设置、由其他测量推算的值、实验室刺激试验和检查剂量）；SCALE_TYP 为 `Doc`/`Nar`/`-`/`Set`/`Multi`
的丢掉；体格检查类只在 `Qn` 或 `Ord` 时留；面板留化验那几个子类，外加生命体征与个人健康记录那几个；对献血制品单位做的检测、输注量和设备的库存属性丢掉。一个码的左侧、右侧与不分侧的兄弟码要么一起留、要么一起丢，否则构建失败。**只删行，不改行**——这是[许可](https://loinc.org/license/)第 3 条的要求；155 行带着别人版权声明的，删掉而不是原样复制。

2026-09-20 的切法把这九族整族丢掉（63,416 个码），而它所依据的基准里没有一条来自这几族，所以损失直到一份眼科报告才显出来（#449）：左右眼的眼轴长度和眼压、CD4 计数、DXA T 值、胎儿生物测量都没有码。整族拿回来，这几族又把基准同样没覆盖的名称改了道：由四项测量推算的胎儿体重答了 `头围`，CD4 细胞刺激比值答了 `TNF-α`。切表现在丢掉这类码；`standardize_build/answer_snapshot.tsv` 记下 40,603 个词表名称各自的答案（每一行别名与覆盖、每一个审校过的中文显示名、常用度前 5,000 的码的长名），哪次切表或哪行别名让其中一个换了答案，`test_answer_snapshot.py` 就会失败，评审时看到的是这个文件的差异。

1.4.x 停在 2.82 的理由已经不存在了：当时轴表和语料来自不同来源，靠折叠后的 `LONG_COMMON_NAME` 接在一起，于是 2.83 改掉 2,842 个名字就断了 3,486 条链接。现在两者从同一个发行版一趟切出，根本没有那个接缝。随之而来的两件事以前做不到——轴表现在带 `TIME_ASPCT`，没有它点尿蛋白和 24 小时尿蛋白会共用一个序列键；也带 `CLASS`，于是一个 10,045 行、需要手工重新生成的门禁文件可以退休了。

**实测，7,354 条真实报告写法。** 在「金标准码在切法内」的 6,992 条上，
覆盖率 0.951，错答率 0.025。另外 362 条里，
330 条期望的是切法丢掉的码（叙述、文档或体检所见类），
24 条期望的是 2.83 自己退役的码，8 条本就不该有码：
解析器对其中 273 条弃答而不是作答，这正是这一刀的目的，不是回归。
1.4.x 还答得出的 DISCOURAGED / DEPRECATED 码，随 `STATUS` 门一起没了。

**LOINC 覆盖的穿戴设备世界比大多数人以为的多。** 它不只有化验套餐：`BDYWGT.*` 管身体成分（`101685-6` 骨量、`73964-9` 肌肉量、`101684-9` 体水分百分比），
`HRTRATE.*` 把静息心率（`40443-4`）和随手一测区分开，还有步数（`41950-7`）、睡眠分期（`93831-6` 深睡、`93830-8` 浅睡）、HRV SDNN（`112429-6`）、最大摄氧量峰值和爬升高度的码。它停在哪里：厂商的复合指标。Garmin 的 Body Battery 和压力分数没有码，这是对的，因为那是一家公司的公式，不是一项测量。

**一个词表覆盖了什么，和我们在它上面的召回率，是两回事**，而这个差距是我们的，不是 LOINC 的：`Body bone mass` 在这里能解析到 `101685-6`，但中文的 `骨量` 解析不出结果，
因为没有别名把它路由过去。
[`res/loinc/resolver_overrides.tsv`](../mirobody/res/loinc/resolver_overrides.tsv) 就是干这个用的：人写下的一行，永远压过索引里的一次表层匹配。

→ [loinc.org](https://loinc.org/) · [许可](https://loinc.org/license/) ·
[发布说明](https://loinc.org/kb/)。下载免费，但需要注册账号，这也是为什么这里发布的是派生词表，而不是源发行版。

→ [数据管线](pipeline.md) · [操作演示](walkthrough.md) ·
[演示数据](../demo/README.md)
