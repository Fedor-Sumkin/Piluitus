# Конфигурация Piutilus

## Разделение настроек и секретов

- `config/settings.json` — общие несекретные параметры: режимы, торговые лимиты, стратегии, фильтры, таймауты, интерфейс и инструменты.
- `config/settings.local.json` — локальные идентификаторы и пути (например, Finam account ID); файл автоматически игнорируется Git.
- `.env` — только секреты: токены, пароли, API keys.
- `.env.example` — безопасный шаблон секретов без рабочих значений.

Новые настройки сначала добавляются в `config/settings.json`. Код продолжает поддерживать старые переменные окружения как временный override, чтобы переход не менял поведение до миграции локального файла.

## Безопасный перенос существующего .env

1. Получите изменения ветки `futures`.
2. Убедитесь, что локальный `.env` находится в корне проекта.
3. Выполните из корня проекта:

   ```bash
   python tools/migrate_env_to_config.py
   ```

4. Скрипт создаст резервную копию `.env`, перенесёт общие настройки в `config/settings.json`, локальные идентификаторы и пути — в `config/settings.local.json`, а в `.env` оставит только секреты.
5. Проверьте конфигурацию и запустите обычные тесты.

Скрипт также переносит локальные идентификаторы и пути, которые могли попасть в старый `settings.json`. Он не выводит значения секретов и не меняет их. Резервную копию не удаляйте до проверки запуска.

## Приоритет значений

До выполнения миграции: переменная процесса / старый `.env` → `config/settings.json` → значение по умолчанию.

После миграции: `config/settings.local.json` → `config/settings.json` → значение по умолчанию. Секреты всегда читаются только из окружения.

## Безопасность

- Не добавляйте токены и пароли в конфигурационные JSON-файлы.
- Не коммитьте `config/settings.local.json`: там могут находиться идентификаторы счёта и локальные пути.
- Не коммитьте `.env` и резервные копии.
- Не храните реальные Finam/VLLM/Telegram credentials в логах.
- PAPER остаётся единственным разрешённым режимом для текущего этапа разработки.



## Futures contract discovery scope

The initial Futures PAPER discovery universe is restricted by
`FUTURES_PAPER.allowed_mics` in `config/settings.json`, defaulting to Finam
MIC `RTSX` (MOEX derivatives). The full Finam active-asset directory may contain
tens of thousands of instruments from unrelated venues; contracts with other
MICs (for example `XNYM`) are counted in diagnostics but are not enriched
through per-contract REST calls. Finam's official guide uses `SBERF@RTSX` as
its futures-symbol example. Expanding the MIC allowlist requires a separate
review of the exchange metadata, contract economics and fee model.

The contract metadata catalog is refreshed automatically every six hours
(`FUTURES_MARKET_DATA.metadata_refresh_interval_sec`). Live market data remains
connected between refreshes; the exact contract session calendars are refreshed
separately every five minutes.

## Futures PAPER risk policy

В `config/settings.json` добавлен отдельный объект `FUTURES_PAPER`. Он
по умолчанию выключен (`enabled: false`). Это независимый переключатель
Research Shadow → локальный PAPER симулятор; он не включает реальные заявки.

Перед разрешением PAPER необходимо заполнить стартовый капитал, риск на сделку,
дневной лимит убытка, лимит маржи, максимальное число подряд убыточных сделок,
максимум открытых позиций и комиссии по каждому контракту. Комиссии требуют
положительного подтверждения источника (`source`) и явного `verified: true`.
Пустые значения и неподтверждённые комиссии не заменяются предположениями.

Расчёт размера позиции учитывает stop-distance, комиссию round-trip, проскальзывание,
доступную маржу, лимит маржи портфеля и шаг количества контракта. Округление
всегда выполняется вниз. Если минимальный лот не помещается в риск-бюджет,
расчёт завершается блокировкой.

При обработке Research Shadow runtime теперь загружает эту политику из
`FUTURES_PAPER` и применяет её как обязательный допуск:
- при `enabled: false` кандидат блокируется с `FUTURES_PAPER_DISABLED`;
- размер позиции рассчитывается из стоп-дистанции, tick value, подтверждённых
  комиссий, проскальзывания и лимита маржи; переданное вызывающей стороной
  количество не используется;
- лимиты дневного убытка, серии убытков, открытых позиций и маржи передаются
  в портфельный риск-контроль;
- комиссия исполнения и комиссия выхода берутся из проверенного расписания
  конкретного контракта, а не из произвольных аргументов вызова.

Даже при включённой политике это остаётся только локальной PAPER-симуляцией:
Finam не получает заявок, а брокерский счёт не смешивается с PAPER-портфелем.
Основной runtime приложения по-прежнему не запускает фьючерсные PAPER-сделки
автоматически. Для активации политики нужны подтверждённые тарифы и заполнение
всех обязательных значений; пока объект выключен, входы гарантированно
блокируются.


## Futures exchange session calendars

`FUTURES_SESSIONS` is an exact-contract-symbol mapping and is empty by
default. A contract cannot pass Futures PAPER readiness without its own
verified profile. Never copy a schedule to another contract unless the
exchange's instrument schedule confirms it.

Each profile requires `timezone`, a non-empty `source`, boolean `verified`,
and `weekly_sessions` keyed by weekday (Monday=0 … Sunday=6). Each session
contains `start`, `end` in local `HH:MM` and optional
`end_day_offset` (0 for same-day, 1 for an overnight session). A date in
`holidays` closes the session whose local start date is that date.
`special_sessions` replaces that weekday's schedule for the exact date; an
empty list means closed.

The calendar resolves only explicitly configured exact contract symbols.
Missing, malformed or unverified schedules fail closed. No MOEX hours,
holidays, early closes or session rollover are inferred by the application.


### Futures PAPER execution profiles

`FUTURES_PAPER.execution_profiles` is an exact qualified-contract-symbol map
and is empty by default. Each enabled contract requires a profile with:
`stop_distance_ticks` (positive integer), `slippage_ticks_per_side`
(non-negative explicit value), a non-empty `source`, and `verified: true`.
These are operator-confirmed PAPER model assumptions, not exchange facts.
Missing or unverified profiles block arming and starting the worker.


### Futures PAPER exit profiles

`FUTURES_PAPER.exit_profiles` is an exact qualified-contract-symbol map and
is empty by default. Each enabled contract requires a verified source, a stop
distance identical to its entry execution profile, take-profit R, breakeven
activation/buffer, trailing activation/distance, partial-profit activation and
fraction, and an exit retry interval. Missing or unverified profiles block
PAPER readiness. Exit fills are simulated only from fresh CONTRACTS-unit book
depth; no fill is assumed when depth is absent or insufficient.


### Futures PAPER adaptive exit policy

An optional `adaptive` object can be added inside an exact-contract
`exit_profiles` entry. It is disabled unless `enabled: true` is explicitly
set. When enabled it requires a non-empty `source`, `verified: true`,
`flow_support_threshold` (-1…1), `weakening_observations` (2…6), and
`scenario_reversal_confirmations` (1…4), and `atr_trailing_multiplier` (positive). The exit manager uses only fresh,
valid Research Shadow flow/structure observations and requires consecutive
confirmation; missing or stale features do not create an exit signal.

The PAPER exit journal stores maximum favorable/adverse excursion (MFE/MAE),
MFE in R and estimated net-per-contract terms, plus realized net PnL at final
close. Repeated unfilled exit attempts and elapsed pending time are surfaced as
diagnostics; these warnings do not fabricate fills or send broker orders.


Каждая запись в `FUTURES_PAPER.fees` обязана явно содержать `currency: "RUB"`. Комиссии без валюты или в иной валюте блокируют конфигурацию: суммы комиссий участвуют в рублёвом риск-бюджете и не конвертируются автоматически.


## Futures PAPER continuous soak acceptance test

The Futures console exposes a separate **Start 2-hour control** action after
the operator has manually started PAPER. The default parameters are stored in
`FUTURES_MARKET_DATA`:

- `paper_soak_duration_sec`: continuous run duration, default `7200`.
- `paper_soak_sample_interval_sec`: background sampling period, default `5`.
- `paper_soak_max_sample_gap_sec`: maximum permitted gap between health samples, default `15`.
- `paper_soak_min_contracts`: minimum number of exact selected contracts, default `2`.

The soak monitor does not start PAPER and does not submit orders. It requires a
running PAPER worker, connected Finam market-data feed, at least two ready
selected contracts, and a consistent local ledger. It fails on stale contract
feeds, local event-delivery loss/rejection/backlog, queue saturation, counter
reset, sampling gap, worker errors, or ledger inconsistency. Manual early stop is
reported as `STOPPED`, never `PASSED`. The report includes observed market
delivery counters and local PAPER activity (orders, fees, realized PnL,
reserved margin and open positions).

This acceptance test validates local WebSocket consumer delivery only.
Provider-side sequence gaps cannot be proven unless Finam exposes sequence
numbers or another authoritative gap-detection field.


## Автоматическое подключение Finam и сбор данных

Для запуска изолированного Futures-приложения нужен только `FINAM_TOKEN`
в `.env`. Пароль от личного кабинета Finam не требуется. `REDIS_PASSWORD`
не требуется для работы Futures; Redis-параметры оставлены только как
необязательная совместимость старых компонентов репозитория.

При запуске приложение автоматически подключается к Finam, получает JWT,
обновляет каталог и спецификации контрактов через Finam и MOEX ISS и запускает
read-only потоки `ORDER_BOOK` и `INSTRUMENT_TRADES` для максимум 15
подтверждённых торгуемых RTSX-контрактов (ближайший активный срок по каждому
базовому инструменту). Каталог и спецификации обновляются раз в 6 часов; точное расписание Finam — раз в 5 минут; WebSocket и авторизация переподключаются автоматически.

PAPER не запускается автоматически. Неизвестная стоимость тика, единицы
объёма, комиссии или профили исполнения/выхода не подменяются предположениями
и продолжают блокировать PAPER. Журнал `data/futures/futures.log` хранится
ротационно (15 MiB на файл); дополнительные данные объёма — в
`data/futures/volume_diagnostics.sqlite3`. Для анализа отправляйте эти файлы,
но никогда не отправляйте `.env` или токен.


Redis не требуется для запуска Futures-приложения. Параметры Redis не размещаются в `config/settings.json` и не должны добавляться в `.env` для Futures. Они оставлены только как необязательные значения по умолчанию для отложенного Telegram/legacy storage контура.
