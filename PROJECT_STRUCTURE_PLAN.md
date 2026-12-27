# План реорганизации структуры PILUITUS

Статус: первый этап реорганизации реализован; продолжается проверка совместимости и оставшихся путей.
База ветки: `fix/bbo-sltp-top15-terminal`.
Назначение: структурная реорганизация без изменения торговой логики.

## Обязательные ограничения

- Не менять алгоритм отбора 88 инструментов и Top-15.
- Не менять условия допуска сигналов, ATR, VWAP, spread, size, BBO TTL и семантику сторон исполнения.
- Не менять риск-лимиты, размер позиции, PAPER-учёт, SL/TP и Finam schedule guards.
- Не удалять файлы только на основании отсутствия очевидного импорта.
- Не переносить .env, секреты, пользовательские данные и локальное виртуальное окружение в Git.
- Сохранить запуск основного приложения из корня: `python main.py`.
- Для служебных скриптов предусмотреть запуск из корня и из их собственной папки.
- Все пути к данным/логам/шаблонам сделать независимыми от текущей рабочей директории, где это безопасно.

## Предварительная целевая структура

```text
Piluitus/
├── main.py                       # Совместимая главная точка входа
├── config.py                     # Общая конфигурация и PROJECT_ROOT
├── requirements.txt
├── .env.example
├── ai/                           # LLM, RAG, знания и новости
├── exchange/                     # Finam API и рыночные данные
├── strategy/                     # Скринер, фильтры, паттерны и signal guards
├── risk/                         # RiskManager и risk limits
├── execution/                    # Исполнение заявок и PAPER engine
├── portfolio/                    # PnL, метрики, экспорт
├── storage/                      # DBManager и адаптеры хранилища
├── monitoring/                   # Логирование и диагностика
├── interface/
│   ├── tg_bot.py
│   └── templates/
├── tools/
│   ├── maintenance/               # clear_redis, clean_rag
│   ├── data/                      # historical_downloader, history_to_rag
│   ├── knowledge/                 # distiller, merge/import scripts
│   └── patches/                   # install/rollback local patch
├── data/
│   ├── historical_ticks/
│   ├── knowledge/
│   └── exports/
├── logs/                          # runtime logs; ignored by Git
├── live_market_logs/              # snapshots; ignored by Git
└── tests/
```

Это целевая схема группировки. Точные подпапки и распределение каждого модуля будут утверждены после полного аудита импортов, динамических импортов, путей и точек запуска.

## Предварительная карта модулей

### Торговое ядро и рыночные данные
- `main.py` — оставить в корне как стабильную точку запуска.
- `finam_client.py` — exchange.
- `screener.py`, `screener_funnel.py`, `signal_guard.py`, `minute_bar_patterns.py` — strategy.
- `candidate_recovery.py` — core/strategy helper.
- `risk_manager.py`, `risk_limits.py` — risk.
- `execution_layer.py` — execution.
- `db_manager.py` — storage.
- `ai_engine.py`, `vllm_client.py`, `dashboard_verdicts.py`, `rag_prompt_utils.py`, `knowledge_parser.py` — ai (dashboard helper may instead belong to interface).
- `news_parser.py` — ai/news.
- `market_logger.py` — monitoring.
- `portfolio_metrics.py`, `pnl_exporter.py` — portfolio.
- `tg_bot.py`, `templates/` — interface.

### Служебные инструменты
- `clear_redis.py` — tools/maintenance. Важно: сейчас вызывает Redis FLUSHALL, то есть очищает ВСЕ базы Redis на выбранном сервере; это destructive utility, запуск должен требовать явного подтверждения и показывать адрес/DB.
- `clean_rag.py` — tools/maintenance. Перезаписывает knowledge JSON и обновляет RAG cache.
- `historical_downloader.py` — tools/data.
- `history_to_rag.py` — tools/data или tools/knowledge (уточнить назначение по выходному формату).
- `rag_ai_distiller.py`, `merge_rules.py`, `import_knowledge/inject_txt_reglement.py` — tools/knowledge.
- `install_local_patch.py`, `rollback_local_patch.py` — tools/patches.
- `evolution_agent.py` — требуется отдельная проверка: файл содержит класс `BaseExecutionEngine`, похожий на устаревшую/дублирующую реализацию `execution_layer.py`. До проверки ссылок и истории не удалять и не перемещать в архив автоматически.
- `clear_redis.py`, `clean_rag.py`, `merge_rules.py`, `history_to_rag.py` и `historical_downloader.py` должны получить надёжные пути от `PROJECT_ROOT` и bootstrap для импорта конфигурации при запуске из своей папки.

### Данные и ресурсы
- `historical_ticks/` → `data/historical_ticks/`.
- `ai_market_knowledge.json`, `ai_market_news.json`, `purified_book_rules.json`, `piluitus_fallback_aof.jsonl`, `trading_journal.json` → после проверки потребителей в `data/knowledge/`, `data/cache/` или `data/state/`.
- `import_knowledge/` → `data/knowledge/sources/`; исполняемые импортёры отделить в `tools/knowledge/`.
- `templates/` → `interface/templates/`; проверить все ссылки FastAPI/Jinja и StaticFiles.
- `trading_logs/`, `live_market_logs/`, отчёты и runtime state не должны коммититься.

## Обнаруженные риски, требующие решения при реализации

1. В проекте много абсолютных импортов вида `from config import ...`, `from db_manager import ...`; простое перемещение модулей сломает запуск. Нужны пакетные импорты и временные root-compatibility shims либо синхронный переход всех импортов.
2. `main.py` содержит пути к шаблонам и runtime-файлам; их нельзя менять механически.
3. `knowledge_parser.py` сейчас вычисляет путь к `ai_market_knowledge.json` относительно расположения самого файла. При переносе путь изменится.
4. Часть инструментов использует относительные пути от текущей директории, а `rag_ai_distiller.py` содержит абсолютный Windows-путь `C:\\projects\\Piluitus\\import_knowledge`.
5. `tg_bot.py` создаёт глобальные объекты и получает ссылки на брокер/движок из `main.py`; при переносе важно сохранить идентичность модуля, чтобы не создать вторые независимые глобальные состояния.
6. `evolution_agent.py` содержит дублирующий класс исполнения и собственную таблицу лотов; выяснить, используется ли он, до любых изменений.
7. `clear_redis.py` использует FLUSHALL; перед запуском добавить безопасный режим подтверждения.
8. В Git-дереве обнаружены `.venv/` и `__pycache__/`. Проверить .gitignore и удалить из отслеживания только генерируемые артефакты; локальные файлы пользователя не затрагивать.
9. Проверить, где реально должны жить `templates`, исторические CSV, RAG JSON, торговый журнал, логи и отчёты, чтобы не сломать старые установки.

## Этапы реализации и проверки

1. Завершить инвентаризацию всех Python-файлов, тестов, импортов, динамических импортов и файловых путей.
2. Добавить пакетную структуру и точки входа.
3. Перенести служебные утилиты первыми; проверить запуск из корня и из папки инструмента.
4. Перенести runtime-модули с совместимыми импортами; проверить отсутствие циклических импортов и дублирующих singleton/global state.
5. Перенести ресурсы и обновить пути.
6. Обновить тесты и добавить smoke tests:
   - импорт главного приложения без старта торгового цикла;
   - импорт Finam/Risk/Execution/AI/Storage;
   - запуск каждого безопасного служебного инструмента в режиме help/dry-run;
   - проверка нахождения шаблонов, конфигурации и данных;
   - pytest.
7. Подготовить отдельную инструкцию GitHub Desktop и локального запуска.

## Текущий статус — обновлено 6 ноября 2026 года

Работа продолжается в отдельной ветке `refactor/project-structure`. Текущая торговая ветка `fix/bbo-sltp-top15-terminal` не изменяется.

### Выполнено

- Реализации основных компонентов распределены по предметным пакетам верхнего уровня (`ai/`, `exchange/`, `execution/`, `monitoring/`, `portfolio/`, `risk/`, `storage/`, `strategy/`) и `interface/`; корневые совместимые импорты сохранены.
- Служебные инструменты распределены по `tools/maintenance/`, `tools/data/`, `tools/knowledge/`.
- Веб-шаблоны перенесены из `templates/` в `interface/templates/`; пути FastAPI/Jinja в `main.py` обновлены.
- 87 исторических CSV перенесены в `data/historical_ticks/`; пути загрузчика и преобразователя истории обновлены.
- Исходные PDF/TXT-документы перенесены в `data/knowledge/sources/`; пути дистиллера, импортёра регламента и RAG-автосканера обновлены. В старой `import_knowledge/` оставлен совместимый launcher для импорта регламента.
- Реализации установщика и отката локальных патчей перенесены в `tools/patches/`. Корневые `install_local_patch.py` и `rollback_local_patch.py` сохранены как совместимые launchers. Пути к `risk_limits.py`, тестам и rollback-файлу внутри пакета установщика исправлены.
- Из Git-дерева удалены отслеживаемое виртуальное окружение `.venv/` и корневой `__pycache__/`; правила ignore расширены на вложенные кэши, `*.py[cod]`, runtime-логи и новые пользовательские файлы в `data/knowledge/sources/`. Уже перенесённые семь источников остаются отслеживаемыми; правило действует на новые файлы. Эти изменения не затрагивают рабочую ветку `fix`.
- Добавлен smoke-набор для проверки новой структуры, наличия перемещённых файлов и запуска patch-launchers из другой рабочей директории.

### Что намеренно оставлено на прежних местах

- `main.py` и `config.py` остаются в корне как точка запуска и единая конфигурация.
- `ai_market_knowledge.json` и `purified_book_rules.json` перенесены в `data/knowledge/`; пути RAG-парсера, генератора истории, импортёра регламента, дистиллера и объединителя правил обновлены.
- `ai_market_news.json`, `piluitus_fallback_aof.jsonl` и `trading_journal.json` пока остаются в корне. AOF является рабочим резервным журналом DBManager; его путь закреплён относительно `PROJECT_ROOT`, чтобы запуск из другой рабочей директории не создавал отдельный файл. `ai_market_news.json` и `trading_journal.json` не перемещаются до подтверждения их потребителей и правил резервирования.
- Старая дублирующая реализация `evolution_agent.py` перенесена в `execution/legacy_evolution_agent.py`; корневой `evolution_agent.py` сохранён как совместимый import-shim. Логика и класс не удалялись и не переписывались. Внутренний динамический импорт `tg_bot` продолжает разрешаться через корневую совместимую обёртку.
- Список тикеров в `historical_downloader.py` не синхронизировался со справочником 88 инструментов: это функциональное изменение, не часть структурного переноса.
- Логика Telegram-бота, ожидающая `piluitus_session_*.txt`, не менялась. Она не совпадает с новой тройкой лог-файлов; это отдельная задача интеграции интерфейса с логированием.

### Расширение статических smoke-проверок

- `tests/test_package_compatibility.py` проверяет все 21 корневой import-shim: каждый должен импортировать правильный пакетный модуль и перенаправлять `sys.modules` на тот же объект.
- `tests/test_project_layout.py` дополнительно проверяет новые пути шаблонов и RAG-ресурсов, точное число перенесённых CSV/PDF, отсутствие прежних корневых путей и правила `.gitignore`.
- Проверки запуска безопасных patch-инструментов с внешней рабочей директории входят в smoke-набор; они не запускают саму установку патча.

### Обязательные проверки перед интеграцией

1. Запустить `pytest -q` в локальном окружении и устранить найденные регрессии.
2. Выполнить smoke-запуск `python main.py` в PAPER, проверить загрузку `interface/templates`, RAG и хранилища.
3. Проверить команды patch-инструментов из корня проекта и из другой рабочей директории.
4. Проверить импорт-совместимость `evolution_agent.py` и его динамический вызов Telegram-бота через корневую обёртку.
5. После проверки перенести структурную работу на актуальную функциональную основу `fix` и подготовить единую интеграционную ветку `develop`. До этого ветки не объединять.

### Важное примечание о локальном окружении

Удаление `.venv/` из Git-дерева не удаляет её из текущей рабочей копии автоматически в рамках этой удалённой операции. Однако при последующем переключении/обновлении локальной копии до коммита, где эти файлы удалены из Git, Git может удалить отслеживаемые файлы окружения из рабочей папки. Перед интеграцией нужно сохранить локальную `.venv` вне репозитория либо быть готовым пересоздать её по `requirements.txt`.

### Ограничение проверки

Изменения подготовлены в GitHub; тесты в локальной Windows-среде проекта здесь не запускались. Наличие smoke-тестов не означает, что они уже прошли.


### Уточнение структуры по замечанию от 6 ноября 2026 года

Промежуточная папка `piluitus/` удалена: она повторяла имя самого проекта и не обозначает отдельный архитектурный слой. Все предметные пакеты находятся непосредственно в корне репозитория: `ai/`, `exchange/`, `execution/`, `monitoring/`, `portfolio/`, `risk/`, `storage/` и `strategy/`. Это не меняет назначение модулей и торговую логику.

Корневые файлы с историческими именами (`ai_engine.py`, `finam_client.py`, `risk_manager.py` и другие) остаются тонкими совместимыми импортами, чтобы существующие точки входа и внешние скрипты продолжали работать. В новых внутренних тестах и коде предметные пакеты импортируются напрямую по кратким путям, например `from strategy import signal_guard`.


## Current architecture addendum — 27 December 2026

The original plan above is a historical record of the initial migration and is superseded by the current runtime structure below.

- Stock signal evaluation is deterministic and lives in `strategy.signal_engine` / `strategy.scalping_strategy`. It does not import, call, or require vLLM, Ollama, an external model server, or a local model client.
- Candidate prechecks are named PRE-SIGNAL. Their separate analytical ceilings remain distinct from final PAPER execution gates; the parameter values and trading thresholds were not changed during the terminology migration.
- The Telegram service monitor reports only real runtime components: Finam market-data feed and deterministic Signal Engine. It no longer reports a fictitious RSS news parser or an in-memory RAG service.
- Redis DBManager no longer exposes unused RAG-rule read/write methods. The corresponding History-to-RAG, JSON merge, TXT-to-RAG, and RAG-cleaning scripts and their root compatibility launchers have been removed.
- `data/knowledge/*.json` and `data/knowledge/sources/` are retained as archived reference material. The trading runtime does not load them. This preserves the source material without implying an active RAG subsystem.
- Historical `llm_*` attribution fields in persisted shadow records are retained solely for backward compatibility with older journals; they do not represent an active model runtime or a decision dependency.
- The terminal status line no longer includes vLLM latency. Signal-verdict compatibility fields remain isolated in `strategy.signal_verdict_compat` until downstream consumers finish migrating.

