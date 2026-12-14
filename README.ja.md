<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/mirobody-icon-dark.svg">
  <img src="docs/images/mirobody-icon.svg" alt="Mirobody" width="72">
</picture>

# Mirobody

**あなたのからだを、データに映す。**

ひとつの標準で、あらゆる情報源をまとめ、あなたの全体像を映し出す。健康の行方を理解するための、長く続く記録です。<br>
このオープンソース版は、その記録を自分のマシンに置きます。検査報告・ウェアラブル・遺伝子ファイルをまとめ、AI エージェントからも MCP で直接使えます。

**[English](README.md)** · **[中文](README.zh-CN.md)** · **日本語** · **[Русский](README.ru.md)**

[![PyPI](https://badgen.net/pypi/v/mirobody?label=PyPI&color=3775A9&icon=pypi)](https://pypi.org/project/mirobody/)
[![License: Apache-2.0](https://badgen.net/badge/license/Apache-2.0/blue)](LICENSE)
[![GitHub stars](https://badgen.net/github/stars/thetahealth/mirobody?icon=github&label=stars)](https://github.com/thetahealth/mirobody/stargazers)
[![Glama](https://glama.ai/mcp/servers/thetahealth/mirobody/badges/score.svg)](https://glama.ai/mcp/servers/thetahealth/mirobody)

**[▶ ライブデモ](https://chat.mirobody.ai/demo?ref=github-readme&lang=ja)** · **[コマンド1つで試す](#コマンド1つでエンジンを試す)** · **[Codespaces で開く](#codespaces-でアプリ全体を試す)** · **[100% ローカル](#すべてを-100-ローカルで動かす)**

</div>

<p align="center">
  <img src="docs/images/ask-own-demo.ja.gif" alt="日本語でコレステロールの変化を尋ねる様子：考えている間は進み具合を1行で示し、同じ検査を別々の名前で記した3つの報告を1本の推移グラフにまとめ、点線の付いた数値を開くと測定値とその元ファイルが表示される" width="880">
</p>
<p align="center"><em>3つの報告、同じ検査に3つの名前。それを1本の推移に。どの数値にも元のファイルが付いています。</em></p>

## 始め方を選ぶ

| やりたいこと | ここから | 必要なもの |
| --- | --- | --- |
| 名称と単位を標準化する（ターミナルでも、AI エージェントの中でも） | [コマンド1つ](#コマンド1つでエンジンを試す) | uv。モデルも API キーも不要 |
| ブラウザでアプリ全体を試す | [GitHub Codespaces](#codespaces-でアプリ全体を試す) | GitHub アカウントと、自分のモデル API キー |
| アプリ・モデル・記録をすべて手元に置く | [Docker で 100% ローカル](#すべてを-100-ローカルで動かす) | Compose 付きの Docker、メモリ 16 GB。API キー不要 |
| Docker を使わずに、アプリと記録を手元に置く | [Docker なし](#docker-なしで動かす) | Debian 13、Ubuntu 24.04 または 26.04、ディストリビューションの PostgreSQL、Python 3.12、自分のモデル API キー |
| 何も動かさずに、自分の記録で使う | [Theta Web](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme) で Mirobody を試す（Theta のモバイルアプリでも利用可） | アカウント |

## コマンド1つでエンジンを試す

[uv をインストール](https://docs.astral.sh/uv/getting-started/installation/)したら、次のコマンドをターミナルに貼り付けてください：

```bash
uvx --python 3.12 mirobody resolve "LDL cholesterol" 血红蛋白 ヘモグロビン "Total Kolesterol" 血脂
```

リポジトリのクローンも、Docker も、モデルも API キーも要りません。Python とパッケージは uv が用意します。初回だけはダウンロードのためにネットワーク接続が必要で、その後のリゾルバは同梱の語彙を使ってオフラインで動きます。

中国語の `血红蛋白` と日本語の `ヘモグロビン` は、どちらも `718-7` になります。`血脂`（中国語で「血中脂質」）は未解決のままです。特定の1つの検査ではなく、カテゴリを指す名前だからです。アプリ全体でも、同じエンジンが名称と単位を標準化します。

<p align="center">
  <img src="docs/images/resolve-demo.ja.gif" alt="mirobody resolve：ヘモグロビンの中国語名と日本語名が同じ LOINC コードに解決され、広すぎるカテゴリは未解決のまま残る" width="880">
</p>

同じエンジンを AI エージェントに渡すこともできます。Claude Code では次のとおりです。

```bash
claude mcp add mirobody -- uvx --python 3.12 mirobody mcp
```

Windows の既定の PowerShell ウィンドウでは、`claude` の代わりに `claude.cmd` を使ってください（[理由](docs/quickstart.ja.md#when-it-does-not-come-up)）。

エージェントに貼り付けた名称・測定値・単位・症状を、キーなしで手元のマシンの中で標準化できるようになります。報告書をまるごと読み取るには、さらに `mirobody[parse]` とモデルキーが必要です。[ほかの MCP クライアント](https://docs.mirobody.ai/ja/tools/mcp-integration#local-terminology-over-stdio)でも同じコマンドを使います。

→ [Python や MCP からエンジンを使う](docs/quickstart.ja.md#a--the-library)

## Codespaces でアプリ全体を試す

自分のモデル API キーを使って、ブラウザで Web アプリを動かします。環境は GitHub が用意するので、手元のコンピューターに Docker や Python を入れる必要はありません。

[![GitHub Codespaces で開く](https://github.com/codespaces/badge.svg)](https://codespaces.new/thetahealth/mirobody?quickstart=1)

1. **Codespace を作成し、** ターミナルで自動セットアップが終わるのを待ちます。アプリ、Postgres、ワーカー、合成デモデータが起動します。
2. **ターミナルに表示されたセットアップリンクを開き、** 自分のモデル API キーを入力します。[OpenRouter](https://openrouter.ai/keys)、[OpenAI](https://platform.openai.com/api-keys)、[Gemini](https://aistudio.google.com/apikey)、[Anthropic](https://platform.claude.com/settings/keys)、DeepSeek、DashScope、または OpenAI 互換のゲートウェイが使えます。キーは実際のリクエストが成功してから保存されます。転送されたアプリのポートは、既定で非公開です。
3. **ログインします。** 「メールコード」タブで `you@mirobody.ai`、コード `111111` を使い、**「コレステロールはどう変化した？」** と聞いてみてください。デモには、あなたの記録と、閲覧のみで共有された `mom@mirobody.ai` の記録を合わせて **2,022 件の測定値** が入っています。
4. **合成サンプルをアップロードします。** 「データ」ページで [`demo/upload/`](demo/) のファイルをアップロードすると、新しい報告が記録に加わる様子を確認できます。お母さんの記録に切り替えて、もう一度聞くこともできます。

アプリと記録は GitHub のクラウドで動き、処理する文書と質問はモデルサービスに送られます。試すときは同梱の合成データを使ってください。Codespaces には[利用上限と課金](https://docs.github.com/en/billing/concepts/product-billing/github-codespaces)があり、モデルの利用料は各モデル提供元から請求されます。終わったら Codespace を停止してください。すべてを自分のマシンで管理したい場合は、次のローカル手順を使います。

## すべてを 100% ローカルで動かす

**アプリ、記録、モデルのすべてが手元のマシンで動きます。モデルの API キーは不要です。** Compose 付きの Docker がスタック全体と [llama.cpp](https://github.com/ggml-org/llama.cpp) を起動し、OpenBMB の [MiniCPM5-2B](https://huggingface.co/openbmb/MiniCPM5-2B) が回答し、[GLM-OCR](https://huggingface.co/zai-org/GLM-OCR) が文書を読み取ります：

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
COMPOSE_PROFILES=local-cpu ./deploy.sh
```

メモリは 16 GB、そのうち少なくとも 8 GB を Docker に割り当ててください。GPU は不要です。Windows では WSL 2 のターミナルでコマンドを実行します。初回起動時はコンテナイメージとモデルの重みをダウンロードするため、ネットワーク接続が必要です。レジストリに届かない場合の対処は[トラブルシューティング](docs/quickstart.ja.md#when-it-does-not-come-up)を参照してください。ダウンロードが済めば、文書の読み取り、標準化、回答はすべてローカルで動きます。CPU での回答には数分かかることがあります。GPU を使う方法は [Mac・NVIDIA・Windows の設定](docs/local-models.ja.md)で説明しています。

スクリプトが表示するアプリのリンクを開きます。ローカルモデルは選択済みです。上と同じデモアカウントでログインし、質問するか、サンプルをアップロードしてください。メモリに余裕があれば（GPU で約 12 GB、CPU なら Docker に約 18 GB）、セットアップページの Medium で [MiniCPM5-15B-A2.5B](https://huggingface.co/openbmb/MiniCPM5-15B-A2.5B) に切り替えられます。評価用の 100 問で正答 95 問（2B は 88 問）、回答時間は約 1.7 倍です。llama.cpp が提供できるモデルならどれでも置き換えられます。選択肢は[モデルの選び方](docs/model-choice.ja.md)で比較しています。

<p align="center">
  <img src="docs/images/setup-demo.ja.gif" alt="初回セットアップ画面：OpenRouter のキーの横でモデル名を編集し、次に 100% このマシンで実行を選ぶと、48 GB の Mac ではページが「大」（Qwen4-35B-A3B）を勧め、llama.cpp サーバーを見つけて2つのモデルを読み込み、準備完了になる" width="880">
</p>

**Docker でクラウドのモデルを使いたい場合は、** ローカルモデルのプロファイルを付けずに `./deploy.sh` を実行し、表示されたセットアップリンクに自分のモデルキーを貼り付けます。アプリと記録はホストに残り、文書と質問はモデルサービスが処理します。

チャットでの計算は、クエリしたもとのデータをそのまま受け取ります。
クラウドのモデルのコードはアプリ内の JavaScript で動き、設定は要りません。
手元のハードウェアで動くモデルは、アプリが Docker デーモンに接続できるとき、ローカルのコンテナで Python を使います。
両方の仕組みは[セットアップとデータの流れ](docs/python-analysis.ja.md)で説明しています。
クエリビューに組み込まれた統計は、計算ツールがなくても使えます。

→ [セルフホストガイド](https://docs.mirobody.ai/ja/self-host) · [ウォークスルー](docs/walkthrough.ja.md) · [サーバーへのデプロイ](https://docs.mirobody.ai/ja/deployment/production)

## Docker なしで動かす

**コンテナを使わず、レジストリから何も取得しません。** Debian または Ubuntu では、pgvector 付きの PostgreSQL をディストリビューション自身のパッケージから、そのリリースのメジャーバージョン（Ubuntu 24.04 は 16、Debian 13 は 17、Ubuntu 26.04 は 18）で入れ、アプリはチェックアウトしたディレクトリから直接動きます。Codespaces の手順と同じインストールです：

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
scripts/install_native.sh   # PostgreSQL、pgvector、Python パッケージ、.env
scripts/start_native.sh     # ワーカーとアプリ（ポート 18060）
```

表示されたリンクを開き、`you@mirobody.ai`、コード `111111` でログインします。デモの記録はすでに入っています。表示されたセットアップリンクでモデルキーを入れると、文書からの抽出と回答が使えるようになります。`install_native.sh` は `sudo` でシステムパッケージを入れ、`postgres` アカウント用の sudoers ルールを1つ書き込みます。どちらも実行中に表示されます。

ローカルモデルは Docker の手順にしかないため、こちらはモデルサービスを使って回答します。それ以外は[手元のマシンに残るもの](#手元のマシンに残るもの)の「ローカル Docker + モデルキー」と同じです。記録はいまインストールした PostgreSQL に保存され、名称からコードへの変換がマシンの外に出ることはありません。

## できること

- **検査機関をまたいで報告を比べる。** PDF、スマートフォンの写真、スプレッドシートなど、23 種類のファイルが1つの履歴にまとまります。どの測定値も、読み取ったページにリンクしています。
- **日々のデータを取り込む。** Apple Health の書き出しデータを読み込んだり、Garmin、Oura、Whoop と連携したりできます。
- **家族を見守る。** 自分の記録を共有してくれる家族を招待したり、ログインしない親の記録を代わりに管理したりできます。
- **健康日記をつける。** `headache since last night, BP 150/95, no fever`（昨夜から頭痛、血圧 150/95、熱なし）は、コード化された症状1件とコード化された測定値2件になります。「no fever」が発熱として記録されることはありません。
- **遺伝子データを調べる。** 23andMe、AncestryDNA、WeGene の書き出しデータや VCF をアップロードし、rsID、遺伝子、領域で質問できます。薬に関する質問には [CPIC](https://cpicpgx.org/) ガイドラインの対応状況を示し、服薬の変更を勧めることはありません。
- **自分のエージェントを使う。** MCP で Claude Code、Codex、Cursor をつないだり、オフラインのエンジンを Python に組み込んだりできます。

Mirobody は診断や処方を行わず、回答は医学的な助言ではありません。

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

モデルは文書を読み、推論します。コードと単位はパッケージに同梱された語彙（[`kernel/`](mirobody/kernel/)、3つの段階が共有するライブラリ）から来るもので、モデルが生成することはありません。[測定値が1ステップずつ標準化される流れ](docs/site/standardization.ja.md) · [測定値がパイプラインをどう通るか](docs/pipeline.md)（英語）。

## 家族を見守る

<p align="center">
  <picture>
    <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="docs/images/care-circle-sharing-mobile-dark.ja.svg">
    <source media="(max-width: 640px)" srcset="docs/images/care-circle-sharing-mobile.ja.svg">
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/care-circle-sharing-dark.ja.svg">
    <img src="docs/images/care-circle-sharing.ja.svg" alt="家族を招待し、自分の記録の閲覧や編集を許すかは本人が選び、共有された記録について質問する。ログインしない家族の記録は、本人が引き継いであなたの権限を選ぶまで、あなたが管理できる" width="920">
  </picture>
</p>

ケアサークルに参加しただけでは、何も共有されません。自分の記録の閲覧や編集をほかのメンバーに許すかどうかは、メンバー一人ひとりが決めます。ログインしない親の記録はあなたが管理でき、本人が記録を引き継いだあとは、あなたに残す権限を本人が選びます。[ウォークスルーで見る](docs/walkthrough.ja.md)。

## 手元のマシンに残るもの

アプリをどこで動かすかと、モデルをどこで動かすかは、別々に選べます。Mirobody が利用状況をどこかへ送信することはありません。

| | Codespaces + モデルキー | ローカル Docker + モデルキー | 100% このマシン |
| --- | --- | --- | --- |
| アプリと保存された記録 | GitHub クラウド上の Codespace | 手元のマシン | 手元のマシン |
| モデルで処理する文書と質問 | モデル提供元に送信（提供元の規約に従う） | モデル提供元に送信（提供元の規約に従う） | 手元のマシンに留まる |
| 名称からコード、単位から UCUM へ（**② 標準化**） | Codespace 内で、同梱の語彙から | 手元のマシンで、ネットワークなし | 手元のマシンで、ネットワークなし |
| モデルの重み | モデル提供元が管理 | モデル提供元が管理 | Hugging Face から一度だけダウンロード |

コマンドラインのリゾルバも、最初のダウンロードが済めば、モデルもネットワークも使わずに手元で動きます。

デバイスのベンダーがデータを受け取るのは、あなたがそのデバイスを連携したあとだけです。自分で管理していないネットワークに公開する前に、[SECURITY.md](SECURITY.md)（英語）を読んでください。サーバーが通信しうる宛先をすべて列挙しています。

## Mirobody を使って開発する

| やりたいこと | ここから |
| --- | --- |
| Claude Code、Codex、Cursor、Gemini CLI で自分の記録を使う | 動いているアプリで **設定 → MCP リンク**（既定で10日間有効）を開き、[クライアントごとの1行設定](https://docs.mirobody.ai/ja/tools/mcp-integration) |
| アプリを動かさずに、オフラインのエンジンを MCP クライアントのツールとして使う | stdio で `uvx --python 3.12 mirobody mcp`（[クライアント設定](https://docs.mirobody.ai/ja/tools/mcp-integration#local-terminology-over-stdio)） |
| DeepSeek Harness の中で Mirobody を使う | コミュニティプラグイン [dsh-plugin-mirobody](https://github.com/zwbao/dsh-plugin-mirobody)（作者 zwbao）：オフラインのエンジンと記録の読み取り専用ツールに、Mirobody タブが付きます |
| 自分のコードで名称と単位を解決する | `pip install mirobody`：オフライン、キー不要、依存は numpy だけ（[ライブラリガイド](docs/quickstart.ja.md#a--the-library)） |
| コーディングエージェントにこの手順を教える | `npx skills add thetahealth/mirobody --skill standardize-health-data`（[skills](skills/README.md)） |
| デバイスのプロバイダーやツールを追加する | `mirobody/collect/providers/` か `mirobody/agent/tools/` にファイルを置く（[CONTRIBUTING](CONTRIBUTING.md)） |
| デプロイせずにアプリを試す | [Mirobody Web デモ](https://chat.mirobody.ai/demo?ref=github-readme&lang=ja)。同じ[合成デモファイル](demo/README.md)を使っています |

MCP で使えるツールは、どれもログイン中の本人の範囲に限られます。4つは記録を読み（測定値、服薬、遺伝子型、ファーマコゲノミクス）、3つは名称と単位を解決します。医学資料の情報源が設定されたデプロイでは、さらに2つのツールで医学資料を検索できます。

stdio サーバーはリリースごとに `ai.thetahealth/mirobody` として公式 MCP Registry に公開されます。このレジストリを読むディレクトリにも掲載されます。たとえば [mcprush](https://mcprush.com/thetahealth/mirobody-mcp) や、サンドボックスで実際に動かして検査する [AddonAudit](https://addonaudit.com/addon/ai-thetahealth-mirobody/) です。新しいバージョンが反映される時期はディレクトリごとに違うので、インストールコマンドはこの README のものを使ってください。

`pip install mirobody` のあと、同じエンジンを Python から使えます：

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
| ルールに従って LOINC 2.83 から切り出した **63,416 個のコード**と、それを指す **1,023,273 個の名称**（LOINC 自身の21言語を含む）。索引が拾えないレポートの書き方は、レビューを経て1行ずつ追加しています | [`fhir_loinc_bundle.NOTICE`](mirobody/res/loinc/fhir_loinc_bundle.NOTICE) · [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) · [測定値が標準化される流れ](docs/site/standardization.md)（いずれも英語） |
| 次元解析つきの **UCUM 単位 345 個**と、デバイス・臨床検査指標の**カタログ項目 902 件** | [標準化の詳細](docs/standardization.md) · [デバイス対応表](docs/device-crosswalk.md)（英語） |
| 23andMe、AncestryDNA、WeGene、MyHeritage、FamilyTreeDNA のエクスポートと GRCh37/GRCh38 の VCF から、**同じ 13 サイト（12 遺伝子）**の判定が得られます。テストデータはパッケージ同梱の 1000 Genomes 公開サンプルです | [`test_packaged_examples.py`](benchmarks/genomics/test_packaged_examples.py) · [公開遺伝子サンプル](mirobody/testing/genomics/README.md)（英語） |
| パッケージは自分の語彙を名乗ります：`mirobody.BUNDLE_VERSION` は `loinc-2.83+2026.10.27-126ecba69782` | `python -c "import mirobody; print(mirobody.BUNDLE_VERSION)"` |
| 公開している健康エージェントのベンチマーク：[ESL-Bench](https://huggingface.co/datasets/mirobody/ESL-Bench)、[MedHall-Bench](https://huggingface.co/datasets/mirobody/MedHall-Bench)、[MedHarm-Bench](https://huggingface.co/datasets/mirobody/MedHarm-Bench) | [`mirobody-eval`](https://github.com/thetahealth/mirobody-eval) · [`benchmarks/`](benchmarks/README.md) |

Mirobody は、Web とモバイルで提供中の個人向け健康アプリ [Theta](https://www.thetahealth.ai/) のエンジンでもあります。

## コントリビューション

いちばん役に立つのは、リゾルバが間違える用語を見つけることです。`mirobody resolve "<用語>"` を実行し、答えが間違っているか空なら、[報告する](https://github.com/thetahealth/mirobody/issues/new?template=wrong-term.yml)か、テストケースを添えて修正を送ってください。語彙はこうして新しい言語に広がってきました。ロシア語の検査項目とエストニア語のビタミンの表記は [#88](https://github.com/thetahealth/mirobody/pull/88)、トルコ語の検査報告の表記は [#140](https://github.com/thetahealth/mirobody/pull/140) で加わり、どれも用語ごとに [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) の1行とテストケース1つです。環境の準備とチェックの手順は [CONTRIBUTING.md](CONTRIBUTING.md)（英語）にあります。

Mirobody について記事や投稿を書くときは、[`docs/images`](./docs/images/README.md) の動画、図、スクリーンショットをそのまま使えます。リポジトリと同じ Apache-2.0 で提供しており、各ファイルの内容は索引（英語）にまとめてあります。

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
