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

**[▶ ライブデモ](https://chat.mirobody.ai/demo?ref=github-readme&lang=ja)** · **[クイックスタート](#クイックスタートdocker-と-api-キー1つ)** · **[100% ローカル](#すべてを-100-ローカルで動かす)** · **[Theta アプリ](#mirobody-と-theta)** · **[組織向け](#組織向け)**

</div>

<p align="center">
  <img src="docs/images/ask-own-demo.ja.gif" alt="日本語でコレステロールの変化を尋ねる様子：考えている間は進み具合を1行で示し、同じ検査を別々の名前で記した3つの報告を1本の推移グラフにまとめ、点線の付いた数値を開くと測定値とその元ファイルが表示される" width="880">
</p>
<p align="center"><em>3つの報告、同じ検査に3つの名前。それを1本の推移に。どの数値にも元のファイルが付いています。</em></p>

## 始め方を選ぶ

| やりたいこと | ここから | 必要なもの |
| --- | --- | --- |
| **自分のマシンでアプリ全体を動かし、クラウドのモデルを使う**（多くの人はここから） | **[Docker + API キー1つ](#クイックスタートdocker-と-api-キー1つ)** | Compose 付きの Docker、モデル API キー1つ |
| 何もインストールせず、ブラウザでアプリ全体を試す | [GitHub Codespaces](#codespaces-でアプリ全体を試す) | GitHub アカウント、モデル API キー1つ |
| モデルも手元に置く | [Docker で 100% ローカル](#すべてを-100-ローカルで動かす) | Compose 付きの Docker、メモリ 16 GB。API キー不要 |
| Docker を使わずにサーバーで動かす | [Docker なし](#docker-なしで動かす) | Debian 13、Ubuntu 24.04 または 26.04、ディストリビューションの PostgreSQL、Python 3.12、モデル API キー1つ |
| 名称と単位の標準化だけを使う（ターミナルでも、AI エージェントの中でも） | [コマンド1つ](#コマンド1つでエンジンを試す) | uv。モデルも API キーも不要 |
| 何も動かさずに、自分の記録で使う | [Theta Web](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme) で Mirobody を試す（[Theta のモバイルアプリ](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme)でも利用可） | アカウント |
| クリニック、保険会社、健康アプリのために運用する | [組織向けの Theta](#組織向け)：プライベートデプロイまたは標準化 API | [support@thetahealth.ai](mailto:support@thetahealth.ai?subject=Theta%20for%20organizations) |

## クイックスタート：Docker と API キー1つ

アプリと記録は手元のマシンで動き、クラウドのモデルが文書を読んで回答を書きます。Compose 付きの Docker を入れて（Windows では WSL 2 のターミナルで）、次を実行します：

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
./deploy.sh
```

1. **キーを1つ貼り付けます。** スクリプトが表示するセットアップリンクを開き、[OpenRouter](https://openrouter.ai/keys)、[OpenAI](https://platform.openai.com/api-keys)、[Gemini](https://aistudio.google.com/apikey)、[Anthropic](https://platform.claude.com/settings/keys)、DeepSeek、DashScope のキー、または画像を読めるモデルを使う OpenAI 互換ゲートウェイのキーを入力します（報告書の写真は画像です）。キーは実際のリクエストが成功してから保存され、あとから**設定 → モデル**で変更できます。初回の実行でキーを渡せば、このページは省けます：`OPENROUTER_API_KEY=sk-or-... ./deploy.sh`
2. **ログインして聞きます。** `http://localhost:18060` を開き、「メールコード」タブで `you@mirobody.ai`、コード `111111` を使ってログインし、**「コレステロールはどう変化した？」** と聞いてみてください。デモには、あなたの記録と、閲覧のみで共有された `mom@mirobody.ai` の記録を合わせて **2,022 件の測定値** が入っています。
3. **報告を追加します。** 「データ」ページで [`demo/upload/`](demo/) の合成サンプルをアップロードすると、同じ推移に加わります。実際の記録を入れる前に、新しいインストールで[サーバー向けの設定](https://docs.mirobody.ai/ja/deployment/production)を済ませてください。

`docker compose exec mirobody mirobody doctor` は、アプリの各部分が使うモデルを表示します。`--probe` を付けると、それぞれに実際のリクエストを送ります。`.env` に手で書いたキーは `docker compose up -d` で反映されます（`restart` では読み直しません）。文書と質問はキーを入れた提供元に送られ、名称と単位の標準化は手元のマシンで行われます（[手元のマシンに残るもの](#手元のマシンに残るもの)）。

→ [セルフホストガイド](https://docs.mirobody.ai/ja/self-host) · [ウォークスルー](docs/walkthrough.ja.md) · [モデルの選び方](docs/model-choice.ja.md)

## Codespaces でアプリ全体を試す

自分のモデル API キーを使って、ブラウザで Web アプリを動かします。環境は GitHub が用意するので、手元のコンピューターに Docker や Python を入れる必要はありません。

[![GitHub Codespaces で開く](https://github.com/codespaces/badge.svg)](https://codespaces.new/thetahealth/mirobody?quickstart=1)

1. **Codespace を作成し、** ターミナルで自動セットアップが終わるのを待ちます。アプリ、Postgres、ワーカー、合成デモデータが起動します。
2. **ターミナルに表示されたセットアップリンクを開き、** [クイックスタート](#クイックスタートdocker-と-api-キー1つ)と同じように、自分のモデル API キーを入力します。転送されたアプリのポートは、既定で非公開です。
3. **ログインします。** 「メールコード」タブで `you@mirobody.ai`、コード `111111` を使い、**「コレステロールはどう変化した？」** と聞いてみてください。
4. **合成サンプルをアップロードします。** 「データ」ページで [`demo/upload/`](demo/) のファイルをアップロードすると、新しい報告が記録に加わる様子を確認できます。お母さんの記録に切り替えて、もう一度聞くこともできます。

アプリと記録は GitHub のクラウドで動き、処理する文書と質問はモデルサービスに送られます。試すときは同梱の合成データを使ってください。Codespaces には[利用上限と課金](https://docs.github.com/en/billing/concepts/product-billing/github-codespaces)があり、モデルの利用料は各モデル提供元から請求されます。終わったら Codespace を停止してください。

## すべてを 100% ローカルで動かす

**アプリ、記録、モデルのすべてが手元のマシンで動きます。モデルの API キーは不要です。** Compose 付きの Docker がスタック全体と [llama.cpp](https://github.com/ggml-org/llama.cpp) を起動し、小型の回答モデルと文書読み取りモデルを動かします：

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
COMPOSE_PROFILES=local-cpu ./deploy.sh
```

メモリは 16 GB、そのうち少なくとも 8 GB を Docker に割り当ててください。GPU は不要です。Windows では WSL 2 のターミナルでコマンドを実行します。初回起動時はコンテナイメージとモデルの重みをダウンロードするため、ネットワーク接続が必要です。レジストリに届かない場合の対処は[トラブルシューティング](docs/quickstart.ja.md#when-it-does-not-come-up)を参照してください。ダウンロードが済めば、文書の読み取り、標準化、回答はすべてローカルで動きます。CPU での回答には数分かかることがあります。GPU を使う方法は [Mac・NVIDIA・Windows の設定](docs/local-models.ja.md)で説明しています。

スクリプトが表示するアプリのリンクを開きます。ローカルモデルは選択済みです。上と同じデモアカウントでログインし、質問するか、サンプルをアップロードしてください。ローカルモデルの選択肢は[モデルの選び方](docs/model-choice.ja.md)で比較しています。

<p align="center">
  <img src="docs/images/setup-demo.ja.gif" alt="初回セットアップ画面：OpenRouter のキーの横でモデル名を編集し、次に 100% このマシンで実行を選んで「小」のサイズのまま進むと、ページが llama.cpp サーバーを見つけ、2つのモデルを読み込んで準備完了になる" width="880">
</p>

チャットでの計算は、クエリしたもとのデータをそのまま受け取ります。
クラウドのモデルのコードはアプリ内の JavaScript で動き、設定は要りません。
手元のハードウェアで動くモデルは、アプリが Docker デーモンに接続できるとき、ローカルのコンテナで Python を使います。
両方の仕組みは[セットアップとデータの流れ](docs/python-analysis.ja.md)で説明しています。
クエリビューに組み込まれた統計は、計算ツールがなくても使えます。

→ [ローカルでモデルを動かす](https://docs.mirobody.ai/ja/local-models) · [サーバーへのデプロイ](https://docs.mirobody.ai/ja/deployment/production)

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
| **② 標準化 Standardize** | `A1c`、`HbA1c`、`ヘモグロビンA1c` を同じコードに、単位を1つの標準にそろえます。すべてオフラインです。出どころも書き方もばらばらな指標が、1つの表に整った行として並びます。特定できない名前は未解決のまま残します。 | [`engine/`](mirobody/engine/) · [`standardize/`](mirobody/standardize/) |
| **③ エージェント Agent** | モデルの記憶ではなく、この表を検索するツールを呼んで答えます。推移、検査機関やデバイスをまたいだ比較、グラフ。どの数値も元のファイルまでたどれるので、うのみにせず確かめられます。 | [`agent/`](mirobody/agent/) |

モデルは文書を読み、推論します。コードと単位はパッケージに同梱された語彙から来るもので、モデルが生成することはありません。[測定値が1ステップずつ標準化される流れ](docs/site/standardization.ja.md) · [測定値がパイプラインをどう通るか](docs/pipeline.md)（英語）。

## 1つの検査に、いくつもの名前

2019年の健康診断には *ヘモグロビン 13.5 g/dL*、2024年に別の病院で受けた検査には *Hemoglobin 135 g/L* と書かれています。並べると別々の検査で、値が10倍に跳ねたように見えますが、実際は同じ検査の同じ値です。医療の世界にはまさにこの問題のための共通コードがありますが、ほとんどの人はその存在を知りません。Mirobody はこれらのコードを使って、10年分のばらばらな報告を1本の推移にまとめます：

| 標準 | 何にコードを付けるか | Mirobody では | 管理団体 |
| --- | --- | --- | --- |
| [LOINC](https://loinc.org/) | あらゆる臨床検査と臨床測定 | `Hemoglobin`、`HGB`、`血红蛋白`、`ヘモグロビン` はすべて `718-7`（血液中のヘモグロビン）になります | [Regenstrief Institute](https://www.regenstrief.org/)。無料で利用可 |
| [UCUM](https://ucum.org/) | 計量単位と、単位どうしの換算 | `13.5 g/dL` と `135 g/L` は同じ量。UCUM 自身の換算係数で換算します | Regenstrief Institute と UCUM Organization |
| [ICPC-3](https://icpc-3.info/) | 症状、訴え、受診理由 | 日記の `頭痛` は `NS01`、`高血圧` は `KD73` になります | WONCA（世界家庭医機構） |

つまり：

- **病院が違っても報告がそろいます。** 検査ごとにコードが1つなので、病院ごとの書き方や言語が違っても、1本の推移になります。
- **単位が変わっても「急変」になりません。** 値は標準の換算係数で換算し、モデルの推測には頼りません。
- **エージェントは書き方ではなくコードで聞きます。** 「HbA1c」と「ヘモグロビンA1c」は同じ質問で、答えも同じです。
- **記録はほかの場所でも読めます。** これらのコードを使う病院や研究のシステムは、同じ行を読めます。遺伝子型は [FHIR](https://hl7.org/fhir/) でエクスポートできます。
- **特定できない名称は未解決のままです。** `血脂`（血中脂質）は1つの検査ではなくカテゴリなので、推測せずコードを付けません。

→ [医療コードのやさしい解説](https://docs.mirobody.ai/ja/concepts/standards) · [測定値が標準化される流れ](docs/site/standardization.ja.md)

## コマンド1つでエンジンを試す

コードを自分の目で確かめてください。[uv をインストール](https://docs.astral.sh/uv/getting-started/installation/)したら、次のコマンドをターミナルに貼り付けてください：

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

## 手元のマシンに残るもの

アプリをどこで動かすかと、モデルをどこで動かすかは、別々に選べます。Mirobody が利用状況をどこかへ送信することはありません。

| | ローカル Docker + モデルキー | Codespaces + モデルキー | 100% このマシン |
| --- | --- | --- | --- |
| アプリと保存された記録 | 手元のマシン | GitHub クラウド上の Codespace | 手元のマシン |
| モデルで処理する文書と質問 | モデル提供元に送信（提供元の規約に従う） | モデル提供元に送信（提供元の規約に従う） | 手元のマシンに留まる |
| 名称からコード、単位から UCUM へ（**② 標準化**） | 手元のマシンで、ネットワークなし | Codespace 内で、同梱の語彙から | 手元のマシンで、ネットワークなし |
| モデルの重み | モデル提供元が管理 | モデル提供元が管理 | Hugging Face から一度だけダウンロード |

コマンドラインのリゾルバも、最初のダウンロードが済めば、モデルもネットワークも使わずに手元で動きます。

デバイスのベンダーがデータを受け取るのは、あなたがそのデバイスを連携したあとだけです。自分で管理していないネットワークに公開する前に、[SECURITY.md](SECURITY.md)（英語）を読んでください。サーバーが通信しうる宛先をすべて列挙しています。

## Mirobody と Theta

Mirobody はオープンソースであり、Theta Health が Web とモバイルで提供する個人向け健康アプリ [Theta](https://www.thetahealth.ai/) の健康データエンジンでもあります。どちらも1人に1つ、標準化され出典をたどれる記録を持ちます。違うのは、誰が動かすかと、どの指標体系が付いてくるかです：

| | **Mirobody オープンソース版** | **Theta** | **組織向けの Theta** |
| --- | --- | --- | --- |
| 何か | このリポジトリ：エンジンと、自分で動かす Web アプリ | Web と Theta モバイルアプリの中にある、あなたの Mirobody | 自組織のインフラで動かす Theta、または API で提供する標準化 |
| 誰が動かすか | あなた自身（自分のマシンやサーバー） | Theta Health | あなたの組織（自前のクラウドやデータセンター）。API は Theta Health が運用 |
| 指標と標準化 | 公開元がリリースしたままの LOINC・UCUM・ICPC-3 と、コミュニティがレビューを経て1行ずつ加えた報告の書き方 | Theta Health が自社で構築した指標体系：600,000 以上の生の指標名を 1,000 以上の標準指標に対応付け、それぞれに単位・基準範囲・換算規則を持たせています。身体年齢や骨折リスクなどの高度な指標もあります | Theta と同じ自社構築の指標体系 |
| プロフェッショナル向けシステム | — | — | 付属（チーム向け） |
| 費用 | 無料（Apache 2.0） | 無料で開始、有料の Pro プラン | 契約による |
| 始め方 | [クイックスタート](#クイックスタートdocker-と-api-キー1つ) | [Theta Web](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme_theta) · [Theta アプリ](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme_theta) | [support@thetahealth.ai](mailto:support@thetahealth.ai?subject=Theta%20for%20organizations) |

Theta のアプリと Web は、社内のクローズドソースの Mirobody 機能によって、オープンソース版を超える高度な指標と、より広い標準化を提供しています。

### 組織向け

多くの人の健康データを扱うクリニック、健診センター、保険会社、健康アプリは、次の2つの形で Theta Health と連携できます：

- **Theta のプライベートデプロイ。** プラットフォーム全体を自組織のクラウドやデータセンターで動かし、記録は自分たちが管理するインフラに保存されます。自社構築の指標体系と、チーム向けのプロフェッショナル向けシステムが付属します。
- **標準化 API。** 手元のシステムにある指標名・値・単位を、どの検査機関・デバイス・言語のものでも送ると、Theta と同じ指標体系に沿った標準指標として、単位をそろえて返します。

ご相談は [support@thetahealth.ai](mailto:support@thetahealth.ai?subject=Theta%20for%20organizations) までメールでどうぞ。オープンソース版は、組織を含めて誰でも無料で使えます。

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
from mirobody.engine import resolve, resolve_reading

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

## コントリビューション

いちばん役に立つのは、リゾルバが間違える用語を見つけることです。`mirobody resolve "<用語>"` を実行し、答えが間違っているか空なら、[報告する](https://github.com/thetahealth/mirobody/issues/new?template=wrong-term.yml)か、テストケースを添えて修正を送ってください。語彙はこうして新しい言語に広がってきました。ロシア語の検査項目とエストニア語のビタミンの表記は [#88](https://github.com/thetahealth/mirobody/pull/88)、トルコ語の検査報告の表記は [#140](https://github.com/thetahealth/mirobody/pull/140) で加わり、どれも用語ごとに [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) の1行とテストケース1つです。環境の準備とチェックの手順は [CONTRIBUTING.md](CONTRIBUTING.md)（英語）にあります。

Mirobody について記事や投稿を書くときは、[`docs/images`](./docs/images/README.md) の動画、図、スクリーンショットをそのまま使えます。リポジトリと同じ Apache-2.0 で提供しており、各ファイルの内容は索引（英語）にまとめてあります。

[HL7 FHIR](https://hl7.org/fhir/)、[Regenstrief Institute](https://www.regenstrief.org/) の [LOINC](https://loinc.org/)、[UCUM](https://ucum.org/)、[ICPC-3](https://icpc-3.info/)（WONCA）、[CPIC](https://cpicpgx.org/)、[llama.cpp](https://github.com/ggml-org/llama.cpp)、[deepagents](https://github.com/langchain-ai/deepagents) の上に作られています。感謝します。用語体系のライセンスは [`LICENSE-3RD-PARTY`](LICENSE-3RD-PARTY) を参照してください。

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
