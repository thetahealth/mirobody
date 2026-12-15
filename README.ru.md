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

**[▶ Онлайн-демо](https://chat.mirobody.ai/demo?ref=github-readme&lang=en)** · **[Быстрый старт](#быстрый-старт-docker-и-один-api-ключ)** · **[100% локально](docs/quickstart.md#run-it-100-locally)** · **[Другие способы запуска](#другие-способы-запуска)**

</div>

<p align="center">
  <img src="docs/images/ask-own-demo.ru.gif" alt="Вопрос по-русски о том, как менялся холестерин: агент показывает каждый шаг, сводит три отчёта, где анализ назван по-разному, в один тренд, а подчёркнутое число открывает измерение и файл, из которого оно взято" width="880">
</p>
<p align="center"><em>Три отчёта — три названия одного анализа. Один тренд, и за каждым числом — исходный файл.</em></p>

## Быстрый старт: Docker и один API-ключ

Приложение и ваши данные работают на вашем компьютере; облачная модель читает документы и пишет ответы. Установите Docker с Compose (в Windows — терминал WSL 2) и выполните:

```bash
git clone --depth 1 https://github.com/thetahealth/mirobody.git && cd mirobody
./deploy.sh
```

Можно обойтись без клонирования и начать с образа, который публикуется на Docker Hub с каждым релизом:

```bash
mkdir mirobody && cd mirobody
docker run --rm --user "$(id -u):$(id -g)" -v "${PWD}:/out" thetahealth4mirobody/mirobody mirobody init /out
docker compose up -d
```

`init` записывает `compose.yaml` и `.env` с новыми ключами для этой установки ([подробности и обновление](docs/quickstart.md#docker-only)). Если Docker Hub недоступен, используйте `./deploy.sh`: он переключится на зеркало.

1. **Вставьте один ключ.** Откройте ссылку настройки, которую выведет `deploy.sh` или `init`, и введите ключ [OpenRouter](https://openrouter.ai/keys), [OpenAI](https://platform.openai.com/api-keys), [Gemini](https://aistudio.google.com/apikey), [Anthropic](https://platform.claude.com/settings/keys), DeepSeek, DashScope или любого OpenAI-совместимого шлюза, чья модель читает изображения. Ключ сохраняется только после успешного настоящего запроса. Чтобы пропустить страницу, передайте ключ при первом запуске: `OPENROUTER_API_KEY=sk-or-... ./deploy.sh`.
2. **Войдите и спросите.** Откройте `http://localhost:18060` и войдите как `you@mirobody.ai` с кодом `111111` на вкладке «Код по почте»; язык интерфейса переключается на «Русский» на той же странице. Спросите **«Как менялся мой холестерин?»** В демо **2 022 измерений** — в вашей карте и в карте `mom@mirobody.ai`, открытой вам только для просмотра.
3. **Добавьте отчёт.** Загрузите синтетический пример из [`demo/upload/`](demo/) на странице «Данные» и посмотрите, как он встаёт в тот же тренд. Прежде чем добавлять настоящие данные, примените [настройки для сервера](https://docs.mirobody.ai/en/deployment/production).

`docker compose exec mirobody mirobody doctor` показывает, какую модель использует каждая часть приложения; с `--probe` каждой отправляется настоящий запрос. Ключ, вписанный в `.env` вручную, применяется командой `docker compose up -d`, а не `restart`. → [Руководство по развёртыванию у себя](https://docs.mirobody.ai/en/self-host) · [Пошаговый обзор](docs/walkthrough.md) · [Какую модель выбрать](docs/model-choice.md)

## Другие способы запуска

- **Модели тоже на своём компьютере:** `COMPOSE_PROFILES=local-cpu ./deploy.sh` запускает MiniCPM5-2B и GLM-OCR — нужно 16 ГБ памяти, не нужны ни видеокарта, ни API-ключ. Страница настройки предлагает также MiniCPM5-15B-A2.5B и Qwen4-35B-A3B и отмечает размер, подходящий компьютеру ([локальные модели](https://docs.mirobody.ai/en/local-models)).
- **Без Docker:** `scripts/install_native.sh` в Debian 13, Ubuntu 24.04 или 26.04 ([шаги](docs/quickstart.md#without-docker)).
- **В браузере:** то же приложение в [GitHub Codespaces](https://codespaces.new/thetahealth/mirobody?quickstart=1), с тем же ключом ([шаги](https://docs.mirobody.ai/en/quickstart#try-it-in-codespaces)).
- **Только движок:** [одна команда](#попробуйте-движок-одной-командой), без модели и без ключа.
- **Ничего не запускать:** ведите свою карту в [Theta Web](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme) или в [мобильном приложении Theta](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme). Для организаций — раздел [Mirobody и Theta](#mirobody-и-theta).

## Что можно делать

- **Сравнивайте отчёты разных лабораторий.** PDF, фото с телефона и таблицы — всего 23 типа файлов — попадают в одну историю, и каждое измерение ссылается на страницу, с которой оно прочитано.
- **Подключайте повседневные данные.** Импортируйте выгрузку Apple Health или подключите Garmin, Oura и Whoop.
- **Заботьтесь о семье.** Каждый участник сам решает, кто видит его карту; карту родителя, который не входит в приложение, можете вести вы ([пошаговый обзор](docs/walkthrough.md)).
- **Ведите дневник здоровья.** `headache since last night, BP 150/95, no fever` превращается в закодированную жалобу и два закодированных измерения; «no fever» не записывается как температура.
- **Изучайте генетические данные.** Загрузите выгрузку 23andMe, AncestryDNA или WeGene либо VCF и спрашивайте по rsID, гену или участку; на вопросы о лекарствах — соответствующие рекомендации [CPIC](https://cpicpgx.org/), но никогда не совет сменить лечение.
- **Используйте своего агента.** Подключите Claude Code, Codex или Cursor по MCP или встройте офлайн-движок в Python.

Mirobody не ставит диагнозы и не назначает лечение; его ответы не являются медицинской консультацией.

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
| **② Стандартизация** | `A1c`, `HbA1c` и `Glycated Hemoglobin` сводятся к одному коду, единицы — к одному стандарту, офлайн: измерения из разрозненных источников ложатся чистыми строками в одну таблицу. Название, которое не удаётся сопоставить, остаётся нераспознанным. | [`standardize/`](mirobody/standardize/) |
| **③ Агент** | Ответы дают инструменты, которые запрашивают эту таблицу, а не память модели: тренды, сравнение лабораторий и устройств, график. Каждое число прослеживается до своего файла, так что его можно проверить, а не принимать на веру. | [`agent/`](mirobody/agent/) |

В медосмотре 2019 года написано *Гемоглобин 13,5 г/дл*, в отчёте другой больницы 2024 года — *Hemoglobin 135 g/L*: на вид два разных анализа и десятикратный скачок, на деле один анализ с одним значением. Это видно благодаря трём открытым системам кодов; коды берутся из словарей, встроенных в пакет ([`kernel/`](mirobody/kernel/) — библиотека, общая для всех трёх этапов), а не из модели:

- **[LOINC](https://loinc.org/)** кодирует лабораторные анализы: `Hemoglobin`, `HGB`, `гемоглобин`, `血红蛋白` и `ヘモグロビン` — это `718-7`.
- **[UCUM](https://ucum.org/)** кодирует единицы и пересчёт между ними: `13.5 g/dL` и `135 g/L` — одно и то же количество.
- **[ICPC-3](https://icpc-3.info/)** кодирует симптомы: запись в дневнике `головная боль` получает `NS01`.

→ [Медицинские коды простыми словами](https://docs.mirobody.ai/en/concepts/standards) · [Как стандартизируется измерение](docs/site/standardization.md) · [Весь конвейер](docs/pipeline.md)

## Попробуйте движок одной командой

Не нужны ни клон репозитория, ни Docker, ни модель, ни ключ. С [установленным uv](https://docs.astral.sh/uv/getting-started/installation/) выполните:

```bash
uvx --python 3.12 mirobody resolve "LDL cholesterol" 血红蛋白 ヘモグロビン "Total Kolesterol" 血脂
```

`血红蛋白` и `ヘモグロビン` дают один и тот же код `718-7`, как и русское `гемоглобин`. `血脂` (липиды крови) остаётся нераспознанным: это категория, а не один анализ. При первом запуске пакет скачивается, дальше распознаватель работает офлайн.

<p align="center"><img src="docs/images/resolve-demo.ru.gif" alt="mirobody resolve: китайское, японское и русское названия гемоглобина дают один код LOINC, а широкая категория остаётся нераспознанной" width="880"></p>

Подключите тот же движок к своему ИИ-агенту — по-прежнему без ключа. В Claude Code (в Windows PowerShell — `claude.cmd`; [другие MCP-клиенты](https://docs.mirobody.ai/en/tools/mcp-integration#local-terminology-over-stdio) используют ту же команду):

```bash
claude mcp add mirobody -- uvx --python 3.12 mirobody mcp
```

## Создавайте на основе Mirobody

| Что вам нужно | С чего начать |
| --- | --- |
| Ваша карта в Claude Code, Codex, Cursor или Gemini CLI | В работающем приложении **Настройки → Ссылка MCP** (по умолчанию действует 10 дней), затем [по строке для каждого клиента](https://docs.mirobody.ai/en/tools/mcp-integration) |
| Офлайн-движок как инструменты в любом MCP-клиенте, без приложения | `uvx --python 3.12 mirobody mcp` по stdio ([настройка клиентов](https://docs.mirobody.ai/en/tools/mcp-integration#local-terminology-over-stdio)) |
| Mirobody внутри DeepSeek Harness | [dsh-plugin-mirobody](https://github.com/zwbao/dsh-plugin-mirobody), плагин сообщества от zwbao |
| Распознавание названий и единиц в вашем коде | `pip install mirobody`: офлайн, без ключа, единственная зависимость — numpy ([руководство по библиотеке](docs/quickstart.md#a--the-library)) |
| Научить этому процессу своего агента-программиста | `npx skills add thetahealth/mirobody --skill standardize-health-data` ([навыки](skills/README.md)) |
| Новый провайдер устройств или инструмент | Добавьте файл в `mirobody/collect/providers/` или `mirobody/agent/tools/` ([CONTRIBUTING](CONTRIBUTING.md)) |

Каждый инструмент, который приложение отдаёт по MCP, ограничен данными вошедшего человека. Stdio-сервер опубликован в официальном реестре MCP как `ai.thetahealth/mirobody`; каталоги подхватывают его по своему расписанию, поэтому строку установки берите отсюда.

```python
from mirobody import resolve, resolve_reading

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
| **66 159 кодов LOINC 2.83** и **1 063 921 название**, указывающих на них: 21 язык самого LOINC и написания из отчётов, добавленные по одной проверенной строке | [`fhir_loinc_bundle.NOTICE`](mirobody/res/loinc/fhir_loinc_bundle.NOTICE) · [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) |
| **345 единиц UCUM** с анализом размерностей и **902 элемента каталога** показателей устройств и лабораторий | [Стандартизация](docs/standardization.md) · [Таблица соответствий устройств](docs/device-crosswalk.md) |
| Выгрузки 23andMe, AncestryDNA, WeGene, MyHeritage и FamilyTreeDNA и VCF на GRCh37 и GRCh38 дают **одни и те же 13 генотипов по 12 генам** на публичных образцах 1000 Genomes, которые входят в пакет | [`test_packaged_examples.py`](benchmarks/genomics/test_packaged_examples.py) · [Публичные примеры генотипов](mirobody/testing/genomics/README.md) |
| Пакет называет свой словарь: `mirobody.BUNDLE_VERSION` равен `loinc-2.83+2026.12.14-1e85bf5ded10` | `python -c "import mirobody; print(mirobody.BUNDLE_VERSION)"` |
| Публичные бенчмарки для медицинских агентов: [ESL-Bench](https://huggingface.co/datasets/mirobody/ESL-Bench), [MedHall-Bench](https://huggingface.co/datasets/mirobody/MedHall-Bench), [MedHarm-Bench](https://huggingface.co/datasets/mirobody/MedHarm-Bench) | [`mirobody-eval`](https://github.com/thetahealth/mirobody-eval) · [`benchmarks/`](benchmarks/README.md) |

## Что остаётся на вашем компьютере

Приложение, ваши данные и каждое сопоставление названия с кодом — всегда, кроме Codespaces: там они в вашем codespace в облаке GitHub. С облачным ключом документы и вопросы, которые должна прочитать модель, уходят её провайдеру, на его условиях; с локальными моделями остаются и они. Производитель устройства видит данные, только когда вы его подключите, а Mirobody никуда не отправляет статистику использования. → [Что покидает компьютер](https://docs.mirobody.ai/en/self-host#what-leaves-the-machine) · [Все адреса, к которым может обращаться сервер](SECURITY.md)

## Mirobody и Theta

Если стандартизировать достаточно данных достаточно долго, появляется нечто новое: полная, непрерывная запись об одном человеческом теле. Мы называем её вашим Mirobody. Хранить её можно в трёх местах:

- **На своём компьютере, с этим репозиторием.** Бесплатно, по лицензии Apache 2.0: вы запускаете его сами, и записи остаются у вас.
- **В приложении [Theta](https://www.thetahealth.ai/), которое хранит её за вас.** Это приложение о здоровье от Theta Health, [в вебе](https://dr.thetahealth.ai/?utm_source=mirobody&utm_medium=github&utm_campaign=mirobody-to-theta&utm_content=readme_theta) и [на телефоне](https://thetaai.onelink.me/RvwS?pid=mirobody&c=mirobody-to-theta&af_channel=github&af_sub1=readme_theta); Mirobody — движок медицинских данных, на котором оно построено.
- **В вашей организации.** Theta Health разворачивает Theta в вашем облаке или дата-центре или предоставляет его стандартизацию через API — в обоих случаях с собственной системой показателей Theta. Пишите на [support@thetahealth.ai](mailto:support@thetahealth.ai?subject=Theta%20for%20organizations).

**Один движок, два стандарта.** Открытая версия и Theta различаются на одном шаге — стандартизации. Обе сопоставляют показатель с выверенным списком; различаются сам список и способ сопоставления:

- **Открытая версия · открытые стандарты.** LOINC для анализов, ICPC-3 для симптомов, UCUM для единиц. Сопоставляют правила, офлайн, и на одни и те же данные ответ всегда один; любой код может проверить кто угодно.
- **Theta · закрытый стандарт.** Более 1000 показателей, которые ведёт наша медицинская команда; они охватывают более 600 000 названий из реальных данных, и у каждого есть единица, референсные диапазоны и правила пересчёта. Модель сопоставляет каждое название с одним из них, сопоставления проверяют врачи, подтверждает пользователь. Расширенные показатели, такие как «возраст тела» и риск переломов, построены на этой системе как внутренние закрытые возможности Mirobody и в открытую версию не входят.

→ [Сравнение трёх вариантов](https://docs.mirobody.ai/en#mirobody-and-theta) (на английском)

## Участие в разработке

Самый полезный вклад — термин, который распознаватель понимает неправильно. Если `mirobody resolve "<термин>"` отвечает неверно или не отвечает вовсе, [сообщите об этом](https://github.com/thetahealth/mirobody/issues/new?template=wrong-term.yml) или пришлите одну строку [`resolver_overrides.tsv`](mirobody/res/loinc/resolver_overrides.tsv) с тестовым случаем: так пришли русские и эстонские ([#88](https://github.com/thetahealth/mirobody/pull/88)) и турецкие ([#140](https://github.com/thetahealth/mirobody/pull/140)) термины. В [CONTRIBUTING.md](CONTRIBUTING.md) — настройка окружения и проверки. Записи экрана и диаграммы в [`docs/images`](./docs/images/README.md) распространяются по Apache-2.0 и готовы для статьи или поста.

Построено на [HL7 FHIR](https://hl7.org/fhir/), [LOINC](https://loinc.org/) от [Regenstrief Institute](https://www.regenstrief.org/), [UCUM](https://ucum.org/), [ICPC-3](https://icpc-3.info/) (WONCA), [CPIC](https://cpicpgx.org/), [llama.cpp](https://github.com/ggml-org/llama.cpp), [deepagents](https://github.com/langchain-ai/deepagents) и локальных моделях [MiniCPM](https://github.com/OpenBMB/MiniCPM) (OpenBMB), [GLM-OCR](https://huggingface.co/zai-org/GLM-OCR) (Z.ai) и [Qwen](https://huggingface.co/Qwen/Qwen4-35B-A3B) — спасибо им. Лицензии на терминологии: [`LICENSE-3RD-PARTY`](LICENSE-3RD-PARTY).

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
