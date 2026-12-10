<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/mirobody-icon-dark.svg">
  <img src="docs/images/mirobody-icon.svg" alt="Mirobody" width="72">
</picture>

# Mirobody

**Зеркало вашего тела в данных.**

Один стандарт, все источники, полная картина вашего здоровья — долговременная медицинская карта, по которой видно, куда оно движется.<br>
Mirobody собирает все ваши медицинские данные — результаты анализов, носимые устройства, фотографии и генетические файлы, — приводит названия и единицы к одному общему стандарту, а ИИ-агент отвечает по этой карте и показывает источник каждого числа.<br>
Этот репозиторий — открытая версия: запускайте её на своём компьютере с одним API-ключом модели или с локальными моделями.

**[English](README.md)** · **[中文](README.zh-CN.md)** · **[日本語](README.ja.md)** · **Русский**

<sub>Веб-приложение, записи экрана и диаграммы на этой странице — на русском. Руководства, на которые она ссылается, пока только на английском.</sub>

[![PyPI](https://badgen.net/pypi/v/mirobody?label=PyPI&color=3775A9&icon=pypi)](https://pypi.org/project/mirobody/)
[![License: Apache-2.0](https://badgen.net/badge/license/Apache-2.0/blue)](LICENSE)
[![GitHub stars](https://badgen.net/github/stars/thetahealth/mirobody?icon=github&label=stars)](https://github.com/thetahealth/mirobody/stargazers)
[![Glama](https://glama.ai/mcp/servers/thetahealth/mirobody/badges/score.svg)](https://glama.ai/mcp/servers/thetahealth/mirobody)

**[▶ Онлайн-демо](https://chat.mirobody.ai/demo?ref=github-readme&lang=en)** · **[Быстрый старт](#быстрый-старт-docker-и-один-api-ключ)** · **[100% локально](#всё-на-100-локально)** · **[Mirobody и Theta](#mirobody-и-theta)**

</div>

<p align="center">
  <img src="docs/images/ask-own-demo.ru.gif" alt="Вопрос по-русски о том, как менялся холестерин: агент показывает каждый шаг, сводит три отчёта, где анализ назван по-разному, в один тренд, а подчёркнутое число открывает измерение и файл, из которого оно взято" width="880">
</p>
<p align="center"><em>Три отчёта — три названия одного анализа. Один тренд, и за каждым числом — исходный файл.</em></p>

## Выберите, с чего начать

| Что вы хотите | С чего начать | Что нужно |
| --- | --- | --- |
| **Запустить всё приложение у себя, с облачной моделью** (с этого начинает большинство) | **[Docker + один API-ключ](#быстрый-старт-docker-и-один-api-ключ)** | Docker с Compose; один API-ключ модели |
| Держать и модели на своём компьютере | [100% локально через Docker](#всё-на-100-локально) | Docker с Compose; 16 ГБ памяти; API-ключ не нужен |
| Запустить на сервере без Docker | [Без Docker](#без-docker) | Debian 13, Ubuntu 24.04 или 26.04; PostgreSQL из дистрибутива; Python 3.12; один API-ключ модели |
| Только стандартизировать названия и единицы — в терминале или в своём ИИ-агенте | [Одна команда](#попробуйте-движок-одной-командой) | uv; ни модели, ни API-ключа |
| Работать со своими данными, ничего не запуская | Mirobody в [Theta Web](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme) или в [мобильном приложении Theta](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme) | Аккаунт |
| Развернуть для клиники, страховой компании или приложения о здоровье | [Theta Health](#mirobody-и-theta): частное развёртывание или API стандартизации | [support@thetahealth.ai](mailto:support@thetahealth.ai?subject=Theta%20for%20organizations) |

## Быстрый старт: Docker и один API-ключ

Приложение и ваши данные работают на вашем компьютере; облачная модель читает документы и пишет ответы. Установите Docker с Compose (в Windows — терминал WSL 2) и выполните:

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
./deploy.sh
```

1. **Вставьте один ключ.** Откройте ссылку настройки, которую выведет скрипт, и введите ключ [OpenRouter](https://openrouter.ai/keys), [OpenAI](https://platform.openai.com/api-keys), [Gemini](https://aistudio.google.com/apikey), [Anthropic](https://platform.claude.com/settings/keys), DeepSeek, DashScope или любого OpenAI-совместимого шлюза, чья модель читает изображения (фотографии отчётов — это изображения). Ключ сохраняется только после успешного настоящего запроса; позже его можно сменить в разделе **Настройки → Модель**. Чтобы пропустить страницу, передайте ключ при первом запуске: `OPENROUTER_API_KEY=sk-or-... ./deploy.sh`.
2. **Войдите и спросите.** Откройте `http://localhost:18060` и войдите как `you@mirobody.ai` с кодом `111111` на вкладке «Код по почте»; язык интерфейса переключается на «Русский» на той же странице. Спросите **«Как менялся мой холестерин?»** В демо **2 022 измерений** — в вашей карте и в карте `mom@mirobody.ai`, открытой вам только для просмотра.
3. **Добавьте отчёт.** Загрузите синтетический пример из [`demo/upload/`](demo/) на странице «Данные» и посмотрите, как он встаёт в тот же тренд. Прежде чем добавлять настоящие данные, примените [настройки для сервера](https://docs.mirobody.ai/en/deployment/production) на чистой установке.

`docker compose exec mirobody mirobody doctor` показывает, какую модель использует каждая часть приложения; с `--probe` каждой отправляется настоящий запрос. Ключ, вписанный в `.env` вручную, применяется командой `docker compose up -d`, а не `restart`. Документы и вопросы уходят провайдеру, чей ключ вы ввели; названия и единицы стандартизируются на вашем компьютере ([что где остаётся](#что-остаётся-на-вашем-компьютере)).

**Нет Docker?** [Откройте то же приложение в GitHub Codespaces](https://codespaces.new/thetahealth/mirobody?quickstart=1) с тем же ключом; приложение и данные тогда работают в облаке GitHub ([шаги](https://docs.mirobody.ai/en/quickstart#try-it-in-codespaces), на английском).

→ [Руководство по развёртыванию у себя](https://docs.mirobody.ai/en/self-host) · [Пошаговый обзор](docs/walkthrough.md) · [Какую модель выбрать](docs/model-choice.md)

## Всё на 100% локально

**Приложение, данные и модели работают на вашем компьютере. API-ключ модели не нужен.** Docker с Compose запускает стек и [llama.cpp](https://github.com/ggml-org/llama.cpp) с небольшой моделью для ответов и моделью для чтения документов:

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
COMPOSE_PROFILES=local-cpu ./deploy.sh
```

Нужно 16 ГБ памяти, из них не меньше 8 ГБ для Docker. Видеокарта не нужна; в Windows выполняйте команды в терминале WSL 2. Для первого запуска нужна сеть, чтобы скачать образы контейнеров и веса моделей; если реестр недоступен, см. [вариант с зеркалом](docs/quickstart.md#when-it-does-not-come-up). После загрузки чтение документов, стандартизация и ответы работают локально. На CPU ответ может занять несколько минут; [настройки для Mac, NVIDIA и Windows](docs/local-models.md) объясняют, как задействовать видеокарту.

Откройте ссылку на приложение, которую выведет скрипт. Локальные модели уже выбраны; войдите с тем же демо-аккаунтом, задайте вопрос или загрузите пример. [Какую модель выбрать](docs/model-choice.md) — сравнение локальных вариантов.

<p align="center">
  <img src="docs/images/setup-demo.ru.gif" alt="Страница первого запуска на русском: имя модели правится рядом с ключом OpenRouter, затем вариант «100% на этом устройстве»: страница находит сервер llama.cpp, показывает его модели, и обе модели готовы" width="880">
</p>

Вычисления в чате получают исходные запрошенные данные напрямую. Код облачной
модели выполняется как JavaScript внутри приложения, без какой-либо настройки;
модель на вашем оборудовании считает на Python в локальном Docker-контейнере,
если приложению доступен демон Docker. [Настройка и потоки данных](docs/python-analysis.md)
описывают оба варианта. Представления запросов дают встроенную статистику и без них.

→ [Локальные модели](https://docs.mirobody.ai/en/local-models) · [Развёртывание на сервере](https://docs.mirobody.ai/en/deployment/production)

## Без Docker

**Ни контейнеров, ни загрузок из реестра.** В Debian или Ubuntu PostgreSQL с pgvector ставится из пакетов самого дистрибутива, в той версии, что в нём есть (16 в Ubuntu 24.04, 17 в Debian 13, 18 в Ubuntu 26.04), а приложение запускается прямо из клона репозитория. Ту же установку выполняет GitHub Codespaces:

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
scripts/install_native.sh   # PostgreSQL, pgvector, Python-пакет, файл .env
scripts/start_native.sh     # воркер и приложение на порту 18060
```

Откройте выведенную ссылку и войдите как `you@mirobody.ai` с кодом `111111`: демо-карта уже заполнена. Ключ модели, введённый по ссылке настройки, добавляет извлечение данных из документов и ответы. `install_native.sh` ставит системные пакеты через `sudo` и записывает одно правило sudoers для учётной записи `postgres` — и сообщает об этом по ходу работы.

Локальные модели есть только в варианте с Docker, поэтому здесь ответы даёт сервис модели. Всё остальное — как в столбце «Локальный Docker + ключ модели» в разделе [что остаётся на вашем компьютере](#что-остаётся-на-вашем-компьютере): данные хранятся в только что установленном PostgreSQL, а сопоставление названия с кодом никогда не покидает компьютер.

## Что можно делать

- **Сравнивайте отчёты разных лабораторий.** PDF, фото с телефона и таблицы — всего 23 типа файлов — попадают в одну историю. Каждое измерение ссылается на страницу, с которой оно прочитано.
- **Подключайте повседневные данные.** Импортируйте выгрузку Apple Health или подключите Garmin, Oura и Whoop.
- **Заботьтесь о семье.** Пригласите человека, который откроет вам свою карту, или ведите карту родителя, который никогда не входит в приложение.
- **Ведите дневник здоровья.** `headache since last night, BP 150/95, no fever` превращается в закодированную жалобу и два закодированных измерения; «no fever» не записывается как температура.
- **Изучайте генетические данные.** Загрузите выгрузку 23andMe, AncestryDNA или WeGene либо VCF и спрашивайте по rsID, гену или участку. На вопросы о лекарствах — соответствующие рекомендации [CPIC](https://cpicpgx.org/), но никогда не совет сменить лечение.
- **Используйте своего агента.** Подключите Claude Code, Codex или Cursor по MCP или встройте офлайн-движок в Python.

Mirobody не ставит диагнозы и не назначает лечение; его ответы не являются медицинской консультацией.

## Забота о близких

<p align="center">
  <picture>
    <source media="(max-width: 640px) and (prefers-color-scheme: dark)" srcset="docs/images/care-circle-sharing-mobile-dark.ru.svg">
    <source media="(max-width: 640px)" srcset="docs/images/care-circle-sharing-mobile.ru.svg">
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/care-circle-sharing-dark.ru.svg">
    <img src="docs/images/care-circle-sharing.ru.svg" alt="Пригласите близкого; он сам решает, можете ли вы просматривать или редактировать его карту; задавайте вопросы о карте, которую он открыл. Карту близкого, который не входит в приложение, можете вести вы, пока он не заберёт её и не решит, какой доступ вам оставить" width="920">
  </picture>
</p>

Вступление в круг близких само по себе ничего не открывает. Каждый участник сам решает, могут ли другие просматривать или редактировать его карту. Карту родителя, который никогда не входит в приложение, можете вести вы, пока он не заберёт её и не решит, какой доступ вам оставить. [Посмотреть в обзоре](docs/walkthrough.md).

## Сбор · Стандартизация · Агент

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/collect-standardize-agent-dark.ru.svg">
  <img src="docs/images/collect-standardize-agent.ru.svg" alt="Сбор анализов, данных устройств и генетики; стандартизация названий и единиц, чтобы источники можно было сравнивать; вопросы по всей истории, и каждый ответ прослеживается до источника" width="920">
</picture>
</p>

| Этап | Что делает | Где |
| --- | --- | --- |
| **① Сбор** | Результаты анализов, данные устройств, фото, генетические файлы и записи дневника поступают из любых источников; каждое измерение хранит файл, из которого взято. | [`collect/`](mirobody/collect/) |
| **② Стандартизация** | `A1c`, `HbA1c` и `Glycated Hemoglobin` сводятся к одному коду, единицы — к одному стандарту, офлайн: измерения из разрозненных источников ложатся чистыми строками в одну таблицу. Название, которое не удаётся сопоставить, остаётся нераспознанным. | [`engine/`](mirobody/engine/) · [`standardize/`](mirobody/standardize/) |
| **③ Агент** | Ответы дают инструменты, которые запрашивают эту таблицу, а не память модели: тренды, сравнение лабораторий и устройств, график. Каждое число прослеживается до своего файла, так что его можно проверить, а не принимать на веру. | [`agent/`](mirobody/agent/) |

Модель читает документы и рассуждает; коды и единицы берутся из словарей, встроенных в пакет, а не из модели. [Как стандартизируется измерение, шаг за шагом](docs/site/standardization.md) · [Как измерение проходит через конвейер](docs/pipeline.md).

## Один анализ — много названий

В медосмотре 2019 года написано *Гемоглобин 13,5 г/дл*, в отчёте другой больницы 2024 года — *Hemoglobin 135 g/L*. Рядом они выглядят как два разных анализа и десятикратный скачок, хотя это один и тот же анализ с одним и тем же значением. В медицине для этой проблемы давно есть общие коды, но о них мало кто слышал. Именно они позволяют Mirobody свести десять лет разрозненных отчётов в один тренд:

| Стандарт | Чему присваивает код | В Mirobody | Кто ведёт |
| --- | --- | --- | --- |
| [LOINC](https://loinc.org/) | Каждому лабораторному анализу и клиническому измерению | `Hemoglobin`, `HGB`, `гемоглобин`, `血红蛋白` и `ヘモグロビン` становятся `718-7` — гемоглобин в крови | [Regenstrief Institute](https://www.regenstrief.org/), бесплатно |
| [UCUM](https://ucum.org/) | Единицам измерения и пересчёту между ними | `13.5 g/dL` и `135 g/L` — одно и то же количество, пересчитанное по коэффициентам самого UCUM | Regenstrief Institute и UCUM Organization |
| [ICPC-3](https://icpc-3.info/) | Симптомам, жалобам и причинам обращения | Запись в дневнике `головная боль` получает `NS01`, `гипертония` — `KD73` | WONCA, Всемирная организация семейных врачей |

Что это даёт:

- **Отчёты разных лабораторий совпадают.** Один код на анализ — один тренд, как бы ни писала его каждая лаборатория и на каком бы языке.
- **Смена единиц — не скачок.** Значения пересчитываются по коэффициентам стандарта, а не по догадке модели.
- **Агент спрашивает по коду, а не по написанию.** «HbA1c» и «гликированный гемоглобин» — один вопрос с одним ответом.
- **Карту можно прочитать и в другом месте.** Больничные и исследовательские системы, использующие эти коды, читают те же строки, а генотипы выгружаются в [FHIR](https://hl7.org/fhir/).
- **Название, которое не удаётся сопоставить, остаётся нераспознанным.** `血脂` (липиды крови) — категория, а не один анализ, поэтому вместо догадки кода нет.

→ [Медицинские коды простыми словами](https://docs.mirobody.ai/en/concepts/standards) · [Как стандартизируется измерение](docs/site/standardization.md) (обе страницы на английском)

## Попробуйте движок одной командой

Посмотрите на коды сами. С [установленным uv](https://docs.astral.sh/uv/getting-started/installation/) вставьте в терминал:

```bash
uvx --python 3.12 mirobody resolve "LDL cholesterol" 血红蛋白 ヘモグロビン "Total Kolesterol" 血脂
```

Не нужны ни клон репозитория, ни Docker, ни модель, ни API-ключ. uv сам подготовит Python и пакет; для первого запуска нужна сеть, чтобы их скачать. Дальше распознаватель работает офлайн по встроенному словарю.

`血红蛋白` и `ヘモグロビン` дают один и тот же код `718-7`, как и русское `гемоглобин`. `血脂` остаётся нераспознанным: это категория, а не один анализ. Тот же движок стандартизирует названия и единицы во всём приложении.

<p align="center">
  <img src="docs/images/resolve-demo.ru.gif" alt="mirobody resolve: китайское, японское и русское названия гемоглобина дают один код LOINC, а широкая категория остаётся нераспознанной" width="880">
</p>

Подключите тот же движок к своему ИИ-агенту. В Claude Code:

```bash
claude mcp add mirobody -- uvx --python 3.12 mirobody mcp
```

В стандартном окне Windows PowerShell запускайте `claude.cmd` вместо `claude`
([почему](docs/quickstart.md#when-it-does-not-come-up)).

После этого агент сможет стандартизировать любое вставленное вами название, значение, единицу или жалобу — на вашем компьютере и без ключа. Чтобы прочитать целый отчёт, нужны ещё `mirobody[parse]` и ключ модели. [Другие MCP-клиенты](https://docs.mirobody.ai/en/tools/mcp-integration#local-terminology-over-stdio) используют ту же команду.

→ [Движок из Python или по MCP](docs/quickstart.md#a--the-library)

## Что остаётся на вашем компьютере

Где работает приложение и где работает модель — два отдельных выбора. Mirobody никуда не отправляет статистику использования.

| | Локальный Docker + ключ модели | 100% на этом компьютере |
| --- | --- | --- |
| Приложение и сохранённые данные | на вашем компьютере | на вашем компьютере |
| Документы и вопросы, отправляемые модели | уходят провайдеру модели, на его условиях | остаются на вашем компьютере |
| Название → код, единица → UCUM (**② Стандартизация**) | на вашем компьютере, без сети | на вашем компьютере, без сети |
| Веса модели | у провайдера модели | скачиваются один раз с Hugging Face |

Распознаватель в командной строке тоже работает на вашем компьютере — без модели и без сети после первой загрузки.

Производители устройств видят данные, только когда вы подключите их устройство. Прежде чем открывать приложение для сети, которую вы не контролируете, прочитайте [SECURITY.md](SECURITY.md): там перечислены все адреса, к которым может обращаться сервер.

## Mirobody и Theta

Если стандартизировать достаточно данных достаточно долго, появляется нечто новое: полная, непрерывная запись об одном человеческом теле. Мы называем её вашим Mirobody. Хранить её можно в трёх местах:

- **На своём компьютере, с этим репозиторием.** Бесплатно, по лицензии Apache 2.0: вы запускаете его сами, и записи остаются у вас.
- **В приложении [Theta](https://www.thetahealth.ai/), которое хранит её за вас.** Это приложение о здоровье от Theta Health, [в вебе](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme_theta) и [на телефоне](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme_theta); Mirobody — движок медицинских данных, на котором оно построено.
- **В вашей организации.** Theta Health разворачивает Theta в вашем облаке или дата-центре или предоставляет его стандартизацию через API — в обоих случаях с собственной системой показателей Theta. Пишите на [support@thetahealth.ai](mailto:support@thetahealth.ai?subject=Theta%20for%20organizations).

Приложение и веб-версия Theta дают расширенные показатели и более широкую стандартизацию благодаря внутренним закрытым возможностям Mirobody, которых нет в открытой версии. → [Сравнение трёх вариантов](https://docs.mirobody.ai/en#mirobody-and-theta) (на английском)

## Создавайте на основе Mirobody

| Что вам нужно | С чего начать |
| --- | --- |
| Ваша карта в Claude Code, Codex, Cursor или Gemini CLI | В работающем приложении **Настройки → Ссылка MCP** (по умолчанию действует 10 дней), затем [по строке для каждого клиента](https://docs.mirobody.ai/en/tools/mcp-integration) |
| Офлайн-движок как инструменты в любом MCP-клиенте, без приложения | `uvx --python 3.12 mirobody mcp` по stdio ([настройка клиентов](https://docs.mirobody.ai/en/tools/mcp-integration#local-terminology-over-stdio)) |
| Mirobody внутри DeepSeek Harness | [dsh-plugin-mirobody](https://github.com/zwbao/dsh-plugin-mirobody), плагин сообщества от zwbao: офлайн-движок и инструменты только для чтения вашей карты, с вкладкой Mirobody |
| Распознавание названий и единиц в вашем коде | `pip install mirobody`: офлайн, без ключа, единственная зависимость — numpy ([руководство по библиотеке](docs/quickstart.md#a--the-library)) |
| Научить этому процессу своего агента-программиста | `npx skills add thetahealth/mirobody --skill standardize-health-data` ([навыки](skills/README.md)) |
| Новый провайдер устройств или инструмент | Добавьте файл в `mirobody/collect/providers/` или `mirobody/agent/tools/` ([CONTRIBUTING](CONTRIBUTING.md)) |
| Попробовать приложение без развёртывания | [Демо Mirobody Web](https://chat.mirobody.ai/demo?ref=github-readme&lang=en) на тех же [синтетических демо-файлах](demo/README.md) |

По MCP стек предоставляет инструменты в пределах прав вошедшего человека: четыре читают вашу карту (измерения, лекарства, генотипы, фармакогеномика), три распознают названия и единицы, и ещё два ищут медицинские справочные материалы, если у развёртывания есть источник знаний.

Stdio-сервер с каждым релизом публикуется в официальном реестре MCP как `ai.thetahealth/mirobody`. Каталоги, которые читают реестр, тоже его показывают — например, [mcprush](https://mcprush.com/thetahealth/mirobody-mcp) и [AddonAudit](https://addonaudit.com/addon/ai-thetahealth-mirobody/), который запускает его в песочнице. Каждый подхватывает новую версию по своему расписанию, поэтому строку установки берите из этого README.

После `pip install mirobody` тот же движок доступен из Python:

```python
from mirobody.engine import resolve, resolve_reading

resolve("гемоглобин").loinc                                    # '718-7'   любой язык, один код
resolve_reading("Холестерин общий", "5.0", "mmol/L").loinc     # '14647-2' код выбирает единица...
resolve_reading("Холестерин общий", "193", "mg/dL").loinc      # '2093-3'  ...массовая, а не молярная
resolve("Нейтрофилы (общ.число)").loinc                        # '770-8'   нейтрофилы/лейкоциты
resolve("血脂").resolved                                       # False    категория, а не один анализ
```

### Цифры, которые можно проверить

| Утверждение | Как проверить |
| --- | --- |
| **803/803** на анализах из обычного медосмотра — на английском, китайском, японском, русском, эстонском и турецком | [`test_engine_coverage.py`](mirobody/tests/test_engine_coverage.py) выводит результат |
| **63 416 кодов LOINC 2.83**, отобранных по правилам, и **1 023 273 названия**, указывающих на них, включая 21 язык самого LOINC; написания из отчётов, которых нет в индексе, добавляются по одной проверенной строке | [`fhir_loinc_bundle.NOTICE`](mirobody/res/loinc/fhir_loinc_bundle.NOTICE) · [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) · [Как стандартизируется измерение](docs/site/standardization.md) |
| **345 единиц UCUM** с анализом размерностей и **902 элемента каталога** показателей устройств и лабораторий | [Стандартизация](docs/standardization.md) · [Таблица соответствий устройств](docs/device-crosswalk.md) |
| Выгрузки 23andMe, AncestryDNA, WeGene, MyHeritage и FamilyTreeDNA и VCF на GRCh37 и GRCh38 дают **одни и те же 13 генотипов по 12 генам**; проверено на публичных образцах 1000 Genomes, которые входят в пакет | [`test_packaged_examples.py`](benchmarks/genomics/test_packaged_examples.py) · [Публичные примеры генотипов](mirobody/testing/genomics/README.md) |
| Пакет называет свой словарь: `mirobody.BUNDLE_VERSION` равен `loinc-2.83+2026.10.27-126ecba69782` | `python -c "import mirobody; print(mirobody.BUNDLE_VERSION)"` |
| Публичные бенчмарки для медицинских агентов: [ESL-Bench](https://huggingface.co/datasets/mirobody/ESL-Bench), [MedHall-Bench](https://huggingface.co/datasets/mirobody/MedHall-Bench), [MedHarm-Bench](https://huggingface.co/datasets/mirobody/MedHarm-Bench) | [`mirobody-eval`](https://github.com/thetahealth/mirobody-eval) · [`benchmarks/`](benchmarks/README.md) |

## Участие в разработке

Самый полезный вклад — термин, который распознаватель понимает неправильно. Запустите `mirobody resolve "<термин>"`; если ответ неверный или пустой, [сообщите об этом](https://github.com/thetahealth/mirobody/issues/new?template=wrong-term.yml) или пришлите исправление с тестовым случаем. Так словарь и расширяется на новые языки: русские названия анализов и эстонские названия витаминов пришли в [#88](https://github.com/thetahealth/mirobody/pull/88), турецкие написания из лабораторных отчётов — в [#140](https://github.com/thetahealth/mirobody/pull/140); каждое — одна строка [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) и один тестовый случай на термин. В [CONTRIBUTING.md](CONTRIBUTING.md) — настройка окружения и проверки.

Пишете о Mirobody? Записи экрана, диаграммы и скриншоты в [`docs/images`](./docs/images/README.md) распространяются по Apache-2.0 и готовы для статьи или поста; в указателе сказано, что показывает каждый файл.

Построено на [HL7 FHIR](https://hl7.org/fhir/), [LOINC](https://loinc.org/) от [Regenstrief Institute](https://www.regenstrief.org/), [UCUM](https://ucum.org/), [ICPC-3](https://icpc-3.info/) (WONCA), [CPIC](https://cpicpgx.org/), [llama.cpp](https://github.com/ggml-org/llama.cpp) и [deepagents](https://github.com/langchain-ai/deepagents) — спасибо им. Лицензии на терминологии: [`LICENSE-3RD-PARTY`](LICENSE-3RD-PARTY).

<div align="center">

**Если Mirobody помог вам разобраться в анализах, звезда поможет найти его следующему человеку.**

<a href="https://www.star-history.com/#thetahealth/mirobody&Date">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://api.star-history.com/svg?repos=thetahealth/mirobody&type=Date&theme=dark" />
    <source media="(prefers-color-scheme: light)" srcset="https://api.star-history.com/svg?repos=thetahealth/mirobody&type=Date" />
    <img alt="Star History Chart" src="https://api.star-history.com/svg?repos=thetahealth/mirobody&type=Date" />
  </picture>
</a>

[Документация](docs/README.md) · [Обсуждения](https://github.com/thetahealth/mirobody/discussions) · [Дорожная карта](docs/roadmap.md) · [Журнал изменений](CHANGELOG.md) · [Безопасность](SECURITY.md) · [AGENTS.md](AGENTS.md)

Apache 2.0 · © 2026 [Theta Health](https://thetahealth.ai)

</div>

<!-- mcp-name: ai.thetahealth/mirobody -->
