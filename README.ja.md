<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/mirobody-icon-dark.svg">
  <img src="docs/images/mirobody-icon.svg" alt="Mirobody" width="72">
</picture>

# Mirobody

**あなたのからだを、データに映す。**

ひとつの標準で、あらゆる情報源をまとめ、あなたの全体像を映し出す。健康の行方を理解するための、長く続く記録です。<br>
Mirobody は、検査報告・ウェアラブル・写真・遺伝子ファイルなど、あなたの健康データをすべて集め、名称と単位をひとつの標準にそろえ、その記録をもとに AI エージェントが答えます。どの数値にも出典が付きます。<br>
このリポジトリはオープンソース版です。モデルの API キー1つ、またはローカルモデルで、自分のマシンで動かせます。

**[English](README.md)** · **[中文](README.zh-CN.md)** · **日本語** · **[Русский](README.ru.md)**

[![PyPI](https://badgen.net/pypi/v/mirobody?label=PyPI&color=3775A9&icon=pypi)](https://pypi.org/project/mirobody/)
[![License: Apache-2.0](https://badgen.net/badge/license/Apache-2.0/blue)](LICENSE)
[![GitHub stars](https://badgen.net/github/stars/thetahealth/mirobody?icon=github&label=stars)](https://github.com/thetahealth/mirobody/stargazers)
[![Glama](https://glama.ai/mcp/servers/thetahealth/mirobody/badges/score.svg)](https://glama.ai/mcp/servers/thetahealth/mirobody)

**[▶ ライブデモ](https://chat.mirobody.ai/demo?ref=github-readme&lang=ja)** · **[クイックスタート](#クイックスタートdocker-と-api-キー1つ)** · **[100% ローカル](#100-ローカルで動かす)** · **[ほかの動かし方](#ほかの動かし方)**

</div>

<p align="center">
  <img src="docs/images/ask-own-demo.ja.gif" alt="日本語でコレステロールの変化を尋ねる様子：考えている間は進み具合を1行で示し、同じ検査を別々の名前で記した3つの報告を1本の推移グラフにまとめ、点線の付いた数値を開くと測定値とその元ファイルが表示される" width="880">
</p>
<p align="center"><em>3つの報告、同じ検査に3つの名前。それを1本の推移に。どの数値にも元のファイルが付いています。</em></p>

## クイックスタート：Docker と API キー1つ

アプリと記録は手元のマシンで動き、クラウドのモデルが文書を読んで回答を書きます（モデルも手元で動かすなら [100% ローカルで動かす](#100-ローカルで動かす) へ）。Compose 付きの Docker を入れて（Windows では WSL 2 のターミナルで）、次を実行します：

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
./deploy.sh
```

clone せずに、リリースごとに Docker Hub で公開しているイメージから始めることもできます：

```bash
mkdir mirobody && cd mirobody
docker run --rm --user "$(id -u):$(id -g)" -v "${PWD}:/out" thetahealth4mirobody/mirobody mirobody init /out
docker compose up -d
```

`init` は `compose.yaml` と、このインストール用の新しい鍵を書いた `.env` を作ります（[詳細とアップグレード](docs/quickstart.ja.md#docker-only)）。Docker Hub につながらない環境では `./deploy.sh` を使ってください。ミラーに切り替えます。

1. **キーを1つ貼り付けます。** `deploy.sh` または `init` が表示するセットアップリンクを開き、[OpenRouter](https://openrouter.ai/keys)、[OpenAI](https://platform.openai.com/api-keys)、[Gemini](https://aistudio.google.com/apikey)、[Anthropic](https://platform.claude.com/settings/keys)、DeepSeek、DashScope のキー、または画像を読めるモデルを使う OpenAI 互換ゲートウェイのキーを入力します。キーは実際のリクエストが成功してから保存されます。このページを省くには、初回の実行でキーを渡します：`OPENROUTER_API_KEY=sk-or-... ./deploy.sh`
2. **ログインして聞きます。** `http://localhost:18060` を開き、「メールコード」タブで `you@mirobody.ai`、コード `111111` を使ってログインし、**「コレステロールはどう変化した？」** と聞いてみてください。デモには、あなたの記録と、閲覧のみで共有された `mom@mirobody.ai` の記録を合わせて **2,022 件の測定値** が入っています。
3. **報告を追加します。** 「データ」ページで [`demo/upload/`](demo/) の合成サンプルをアップロードすると、同じ推移に加わります。実際の記録を入れる前に、[サーバー向けの設定](https://docs.mirobody.ai/ja/deployment/production)を済ませてください。

`docker compose exec mirobody mirobody doctor` は、アプリの各部分が使うモデルを表示します。`--probe` を付けると、それぞれに実際のリクエストを送ります。`.env` に手で書いたキーは `docker compose up -d` で反映されます（`restart` では読み直しません）。→ [セルフホストガイド](https://docs.mirobody.ai/ja/self-host) · [ウォークスルー](docs/walkthrough.ja.md) · [モデルの選び方](docs/model-choice.ja.md)

## 100% ローカルで動かす

**アプリも、記録も、モデルも、すべて手元のマシンで動きます。モデルの API キーは要りません。** Docker Compose がアプリと [llama.cpp](https://github.com/ggml-org/llama.cpp) を起動し、llama.cpp は2つのモデルを動かします。1つが質問に答え、もう1つが文書を読みます。

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
COMPOSE_PROFILES=local-cpu ./deploy.sh
```

メモリは 16 GB、そのうち少なくとも 8 GB を Docker に割り当ててください。GPU は不要です。Windows では WSL 2 のターミナルで実行します。初回起動時にコンテナイメージとモデルの重みをダウンロードし、それ以降は文書の読み取りも、標準化も、回答も手元のマシンだけで行われます。CPU では回答に数分かかることがあります。スクリプトが表示するリンクを開き、クイックスタートのデモアカウントでログインして、質問してみてください。

スクリプトが起動するのは「小」です。セットアップページでは3つのサイズすべてを選べ、このマシンに合うサイズに印が付きます。

| サイズ | 回答するモデル | ダウンロード（GLM-OCR 込み） | 動作環境 |
| --- | --- | --- | --- |
| **小**（既定） | MiniCPM5-2B | 約 4.1 GB | メモリ 16 GB、GPU 不要 |
| **中** | MiniCPM5-15B-A2.5B | 約 10.6 GB | メモリ 24 GB の Mac、または VRAM 16 GB の NVIDIA GPU |
| **大** | Qwen4-35B-A3B | 約 31.0 GB | メモリ 48 GB の Mac、または VRAM 24 GB の NVIDIA GPU とメモリ 32 GB |

3つとも、文書は GLM-OCR が読みます。NVIDIA GPU があれば `COMPOSE_PROFILES=local ./deploy.sh` を使います。Apple シリコンの Mac では、Docker コンテナが Mac の GPU を使えないため、llama.cpp をホストで直接動かします：[Mac、NVIDIA、Windows の構成](docs/local-models.ja.md#quick-start)。

<p align="center">
  <img src="docs/images/setup-demo.ja.gif" alt="初回セットアップ画面：OpenRouter のキーの横でモデル名を編集し、次に 100% このマシンで実行を選ぶと、48 GB の Mac ではページが「大」（Qwen4-35B-A3B）を勧め、llama.cpp サーバーを見つけて2つのモデルを読み込み、準備完了になる" width="880">
</p>

→ [ローカルモデル](https://docs.mirobody.ai/ja/local-models) · [モデルの選び方](docs/model-choice.ja.md) · [計測結果](benchmarks/local_models/README.md)

## ほかの動かし方

- **Docker なし：** Debian 13、Ubuntu 24.04 または 26.04 で `scripts/install_native.sh` を実行します（[手順](docs/quickstart.ja.md#without-docker)）。
- **ブラウザで：** 同じキーで、同じアプリを [GitHub Codespaces](https://codespaces.new/thetahealth/mirobody?quickstart=1) で開けます（[手順](https://docs.mirobody.ai/ja/quickstart#try-it-in-codespaces)）。
- **エンジンだけ：** [コマンド1つ](#コマンド1つでエンジンを試す)。モデルもキーも要りません。
- **何も動かさない：** [Theta Web](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme) か [Theta のモバイルアプリ](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme)で、自分の記録に使えます。組織で使う場合は [Mirobody と Theta](#mirobody-と-theta) を見てください。

## できること

- **検査機関をまたいで報告を比べる。** PDF、スマートフォンの写真、スプレッドシートなど、23 種類のファイルが1つの履歴にまとまり、どの測定値も読み取ったページにリンクしています。
- **日々のデータを取り込む。** Apple Health の書き出しデータを読み込んだり、Garmin、Oura、Whoop と連携したりできます。
- **家族を見守る。** 自分の記録を誰に見せるかは本人が決めます。ログインしない親の記録は、あなたが管理できます（[しくみ](#家族を見守る)）。
- **健康日記をつける。** `headache since last night, BP 150/95, no fever`（昨夜から頭痛、血圧 150/95、熱なし）は、コード化された症状1件とコード化された測定値2件になります。「no fever」が発熱として記録されることはありません。
- **遺伝子データを調べる。** 23andMe、AncestryDNA、WeGene の書き出しデータや VCF をアップロードし、rsID、遺伝子、領域で質問できます。薬に関する質問には [CPIC](https://cpicpgx.org/) ガイドラインの対応状況を示し、服薬の変更を勧めることはありません。
- **自分のエージェントを使う。** MCP で Claude Code、Codex、Cursor をつないだり、オフラインのエンジンを Python に組み込んだりできます。

Mirobody は診断や処方を行わず、回答は医学的な助言ではありません。

## 家族を見守る

<p align="center">
  <picture>
    <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="docs/images/care-circle-sharing-mobile-dark.ja.svg">
    <source media="(max-width: 640px)" srcset="docs/images/care-circle-sharing-mobile.ja.svg">
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/care-circle-sharing-dark.ja.svg">
    <img src="docs/images/care-circle-sharing.ja.svg" alt="家族を招待し、自分の記録の閲覧や編集を許すかは本人が選び、共有された記録について質問する。ログインしない家族の記録は、本人が引き継いであなたの権限を選ぶまで、あなたが管理できる" width="920">
  </picture>
</p>

ケアサークルに参加しただけでは、何も共有されません。自分の記録の閲覧や編集をほかのメンバーに許すかどうかは本人が決め、ほかの誰もその選択を代わりにすることはできません。ログインしない親の記録は、あなたが管理できます。本人が自分でログインしたくなったら、記録を引き継ぎ、編集・閲覧・なしのうちどれをあなたに残すかを選びます。デモでは `mom@mirobody.ai` が記録を閲覧のみであなたに共有しているので、その記録について質問はできますが、変更はできません。

→ [ウォークスルーで見る](docs/walkthrough.ja.md) · [共有のルールを表で出力する](examples/06_care_circle_rules.py)

## 収集 · 標準化 · エージェント

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/collect-standardize-agent-dark.ja.svg">
  <img src="docs/images/collect-standardize-agent.ja.svg" alt="報告書、デバイスのデータ、遺伝子データを収集し、名称と単位を標準化して出どころの違うデータを比べられるようにし、履歴全体に質問して各回答を出典までたどる" width="920">
</picture>
</p>

| 段階 | 何をするか | 場所 |
| --- | --- | --- |
| **① 収集 Collect** | レポート、デバイス、写真、遺伝子ファイル、日記をあらゆる出どころから取り込みます。どの測定値も元のファイルを保持します。 | [`collect/`](mirobody/collect/) |
| **② 標準化 Standardize** | `A1c`、`HbA1c`、`ヘモグロビンA1c` を同じコードに、単位を1つの標準にそろえます。すべてオフラインです。出どころも書き方もばらばらな指標が、1つの表に整った行として並びます。特定できない名前は未解決のまま残します。 | [`standardize/`](mirobody/standardize/) |
| **③ エージェント Agent** | モデルの記憶ではなく、この表を検索するツールを呼んで答えます。推移、検査機関やデバイスをまたいだ比較、グラフ。どの数値も元のファイルまでたどれるので、うのみにせず確かめられます。 | [`agent/`](mirobody/agent/) |

2019年の健康診断には *ヘモグロビン 13.5 g/dL*、2024年に別の病院で受けた検査には *Hemoglobin 135 g/L* と書かれています。別々の検査で、値が10倍に跳ねたように見えますが、実際は同じ検査の同じ値です。それを示すのが、公開されている3つの医療コードです。コードはパッケージに同梱された語彙（[`kernel/`](mirobody/kernel/)、3つの段階が共有するライブラリ）から来るもので、モデルが生成することはありません：

- **[LOINC](https://loinc.org/)** は検査項目のコード：`Hemoglobin`、`HGB`、`血红蛋白`、`ヘモグロビン` はすべて `718-7` です。
- **[UCUM](https://ucum.org/)** は単位のコードで、単位どうしの換算も決めます：`13.5 g/dL` と `135 g/L` は同じ量です。
- **[ICPC-3](https://icpc-3.info/)** は症状のコード：日記の `頭痛` は `NS01` になります。

→ [医療コードのやさしい解説](https://docs.mirobody.ai/ja/concepts/standards) · [測定値が標準化される流れ](docs/site/standardization.ja.md) · [パイプライン全体](docs/pipeline.md)（英語）

## コマンド1つでエンジンを試す

リポジトリのクローンも、Docker も、モデルも API キーも要りません。[uv をインストール](https://docs.astral.sh/uv/getting-started/installation/)して、次を実行します：

```bash
uvx --python 3.12 mirobody resolve "LDL cholesterol" 血红蛋白 ヘモグロビン "Total Kolesterol" 血脂
```

中国語の `血红蛋白` と日本語の `ヘモグロビン` は、どちらも `718-7` になります。`血脂`（中国語で「血中脂質」）は未解決のままです。1つの検査ではなく、カテゴリを指す名前だからです。初回だけパッケージをダウンロードし、その後のリゾルバはオフラインで動きます。

<p align="center"><img src="docs/images/resolve-demo.ja.gif" alt="mirobody resolve：ヘモグロビンの中国語名と日本語名が同じ LOINC コードに解決され、広すぎるカテゴリは未解決のまま残る" width="880"></p>

同じエンジンを、キーなしのまま AI エージェントに渡せます。Claude Code では次のとおりです（Windows の PowerShell では `claude.cmd`。[ほかの MCP クライアント](https://docs.mirobody.ai/ja/tools/mcp-integration#local-terminology-over-stdio)でも同じコマンドです）：

```bash
claude mcp add mirobody -- uvx --python 3.12 mirobody mcp
```

## Mirobody を使って開発する

| やりたいこと | ここから |
| --- | --- |
| Claude Code、Codex、Cursor、Gemini CLI で自分の記録を使う | 動いているアプリで **設定 → MCP リンク**（既定で10日間有効）を開き、[クライアントごとの1行設定](https://docs.mirobody.ai/ja/tools/mcp-integration) |
| アプリを動かさずに、オフラインのエンジンを MCP クライアントのツールとして使う | stdio で `uvx --python 3.12 mirobody mcp`（[クライアント設定](https://docs.mirobody.ai/ja/tools/mcp-integration#local-terminology-over-stdio)） |
| DeepSeek Harness の中で Mirobody を使う | コミュニティプラグイン [dsh-plugin-mirobody](https://github.com/zwbao/dsh-plugin-mirobody)（作者 zwbao） |
| 自分のコードで名称と単位を解決する | `pip install mirobody`：オフライン、キー不要、依存は numpy だけ（[ライブラリガイド](docs/quickstart.ja.md#a--the-library)） |
| コーディングエージェントにこの手順を教える | `npx skills add thetahealth/mirobody --skill standardize-health-data`（[skills](skills/README.md)） |
| デバイスのプロバイダーやツールを追加する | `mirobody/collect/providers/` か `mirobody/agent/tools/` にファイルを置く（[CONTRIBUTING](CONTRIBUTING.md)） |

アプリが MCP で提供するツールは、どれもログイン中の本人の範囲に限られます。stdio サーバーは `ai.thetahealth/mirobody` として公式 MCP Registry に載っています。各ディレクトリへの反映時期はまちまちなので、インストールコマンドはここのものを使ってください。

```python
from mirobody import resolve, resolve_reading

resolve("ヘモグロビン").loinc                                 # '718-7'   どの言語でも同じコード
resolve_reading("総コレステロール", "5.0", "mmol/L").loinc    # '14647-2' 単位がコードを決める……
resolve_reading("総コレステロール", "193", "mg/dL").loinc     # '2093-3'  ……モル濃度ではなく質量濃度
resolve("空腹時血糖").loinc                                   # '1558-6'  Fasting glucose
resolve("血脂").resolved                                     # False    1つの検査ではなくカテゴリ
```

### 確かめられる数字

| 主張 | 確かめ方 |
| --- | --- |
| 一般的な健康診断に載る検査名で **803/803**（英語、中国語、日本語、ロシア語、エストニア語、トルコ語） | [`test_engine_coverage.py`](mirobody/tests/test_engine_coverage.py) がスコアを表示します |
| LOINC 2.83 の **63,416 個のコード**と、それを指す **1,023,273 個の名称**。LOINC 自身の21言語に、レビューを経て1行ずつ追加した報告書の表記を加えたものです | [`fhir_loinc_bundle.NOTICE`](mirobody/res/loinc/fhir_loinc_bundle.NOTICE) · [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv)（英語） |
| 次元解析つきの **UCUM 単位 345 個**と、デバイス・臨床検査指標の**カタログ項目 902 件** | [標準化の詳細](docs/standardization.md) · [デバイス対応表](docs/device-crosswalk.md)（英語） |
| 23andMe、AncestryDNA、WeGene、MyHeritage、FamilyTreeDNA のエクスポートと GRCh37/GRCh38 の VCF から、パッケージ同梱の 1000 Genomes 公開サンプルで**同じ 13 サイト（12 遺伝子）**の判定が得られます | [`test_packaged_examples.py`](benchmarks/genomics/test_packaged_examples.py) · [公開遺伝子サンプル](mirobody/testing/genomics/README.md)（英語） |
| パッケージは自分の語彙を名乗ります：`mirobody.BUNDLE_VERSION` は `loinc-2.83+2026.10.27-126ecba69782` | `python -c "import mirobody; print(mirobody.BUNDLE_VERSION)"` |
| 公開している健康エージェントのベンチマーク：[ESL-Bench](https://huggingface.co/datasets/mirobody/ESL-Bench)、[MedHall-Bench](https://huggingface.co/datasets/mirobody/MedHall-Bench)、[MedHarm-Bench](https://huggingface.co/datasets/mirobody/MedHarm-Bench) | [`mirobody-eval`](https://github.com/thetahealth/mirobody-eval) · [`benchmarks/`](benchmarks/README.md) |

## 手元のマシンに残るもの

アプリ、あなたの記録、名称からコードへの変換は、つねに手元のマシンに残ります（Codespaces の場合は、GitHub のクラウド上にあるあなたの codespace に置かれます）。クラウドのキーを使う場合、モデルが読む文書と質問はその提供元に送られ、提供元の規約に従います。ローカルモデルなら、それも外に出ません。デバイスのベンダーがデータを受け取るのは、あなたが連携したあとだけで、Mirobody が利用状況をどこかへ送ることはありません。→ [この端末の外に出るデータ](https://docs.mirobody.ai/ja/self-host#what-leaves-the-machine) · [サーバーが通信しうる宛先の一覧](SECURITY.md)（英語）

## Mirobody と Theta

十分な量のデータを十分な期間にわたって標準化すると、新しいものが現れます。ひとりの身体についての、完全で連続した記録です。私たちはそれを「あなたの Mirobody」と呼びます。置き場所は3つあります：

- **自分のマシンに、このリポジトリで。** Apache 2.0 で無料。自分で動かし、記録は自分で持ちます。
- **[Theta](https://www.thetahealth.ai/) に預ける。** Theta は Theta Health の個人向け健康アプリで、[Web](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme_theta) と[モバイル](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme_theta)で使えます。Mirobody はその背後にある健康データエンジンです。
- **組織の中に。** Theta Health は、Theta を自組織のクラウドやデータセンターにプライベートデプロイする形と、その標準化を API で提供する形を用意しています。どちらも Theta 独自の指標体系を使います。[support@thetahealth.ai](mailto:support@thetahealth.ai?subject=Theta%20for%20organizations) までご連絡ください。

**同じエンジン、2つの標準。** オープンソース版と Theta の違いは、標準化という1つのステップにあります。どちらも整備されたリストに照らしてコードを付けますが、リストそのものと照合のしかたが異なります：

- **オープンソース版 · 公開標準。** 検査は LOINC、症状は ICPC-3、単位は UCUM。オフラインでルールに沿って照合し、同じ入力には毎回同じ結果を返します。どのコードも誰でも確かめられます。
- **Theta · 非公開の独自標準。** 医学チームが整備した 1,000 項目以上の指標で、実データに現れた 600,000 以上の名称をカバーし、それぞれに単位・基準範囲・換算規則を持たせています。モデルが各名称をそのいずれかに照合し、医師のレビューとユーザーの確認を経ます。身体年齢や骨折リスクなどの高度な指標はこの体系の上に作られた社内のクローズドソースの Mirobody 機能で、オープンソース版には含まれません。

→ [3つの比較](https://docs.mirobody.ai/ja#mirobody-and-theta)

## コントリビューション

いちばん役に立つのは、リゾルバが間違える用語を見つけることです。`mirobody resolve "<用語>"` の答えが間違っているか空なら、[報告する](https://github.com/thetahealth/mirobody/issues/new?template=wrong-term.yml)か、[`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) の1行にテストケースを添えて送ってください。ロシア語とエストニア語（[#88](https://github.com/thetahealth/mirobody/pull/88)）、トルコ語（[#140](https://github.com/thetahealth/mirobody/pull/140)）はこうして加わりました。環境の準備とチェックの手順は [CONTRIBUTING.md](CONTRIBUTING.md)（英語）にあります。[`docs/images`](./docs/images/README.md) の動画と図は Apache-2.0 で、記事や投稿にそのまま使えます。

[HL7 FHIR](https://hl7.org/fhir/)、[Regenstrief Institute](https://www.regenstrief.org/) の [LOINC](https://loinc.org/)、[UCUM](https://ucum.org/)、[ICPC-3](https://icpc-3.info/)（WONCA）、[CPIC](https://cpicpgx.org/)、[llama.cpp](https://github.com/ggml-org/llama.cpp)、[deepagents](https://github.com/langchain-ai/deepagents)、そしてローカルモデルの [MiniCPM](https://github.com/OpenBMB/MiniCPM)（OpenBMB）、[GLM-OCR](https://huggingface.co/zai-org/GLM-OCR)（Z.ai）、[Qwen](https://huggingface.co/Qwen/Qwen4-35B-A3B) の上に作られています。感謝します。用語体系のライセンスは [`LICENSE-3RD-PARTY`](LICENSE-3RD-PARTY) を参照してください。

<div align="center">

**Mirobody で検査結果が読み解けたなら、Star を付けてください。次の誰かが見つけやすくなります。**

<a href="https://www.star-history.com/#thetahealth/mirobody&Date">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://api.star-history.com/svg?repos=thetahealth/mirobody&type=Date&theme=dark" />
    <source media="(prefers-color-scheme: light)" srcset="https://api.star-history.com/svg?repos=thetahealth/mirobody&type=Date" />
    <img alt="Star History のグラフ" src="https://api.star-history.com/svg?repos=thetahealth/mirobody&type=Date" />
  </picture>
</a>

[ドキュメント](docs/README.md) · [ディスカッション](https://github.com/thetahealth/mirobody/discussions) · [ロードマップ](docs/roadmap.md) · [変更履歴](CHANGELOG.md) · [セキュリティ](SECURITY.md) · [AGENTS.md](AGENTS.md)（いずれも英語）

Apache 2.0 · © 2026 [Theta Health](https://thetahealth.ai)

</div>

<!-- mcp-name: ai.thetahealth/mirobody -->
