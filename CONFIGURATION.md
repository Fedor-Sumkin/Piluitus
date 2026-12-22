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
Finam MIC `RTSX` (the provider's identifier for the selected derivatives market). The full Finam active-asset directory may contain
tens of thousands of instruments from unrelated venues; contracts with other
MICs (for example `XNYM`) are counted in diagnostics but are not enriched
through per-contract REST calls. Finam's official guide uses `SBERF@RTSX` as
its futures-symbol example. Expanding the MIC allowlist requires a separate
review of the exchange metadata, contract economics and fee model.

The contract metadata catalog is refreshed automatically every six hours
(`FUTURES_MARKET_DATA.metadata_refresh_interval_sec`). Live market data remains
connected between refreshes; the exact contract session calendars are refreshed
separately every five minutes.

During initial discovery, exact configured strategy contracts are enriched
before the remaining RTSX futures. Once their metadata and selected unit
profiles are validated, the runtime can start read-only Finam market streams
for those contracts while the rest of the catalog continues loading. This is
only an early data-warm-up optimization: the temporary registry is explicitly
marked incomplete, and `CONTRACT_CATALOG_INCOMPLETE` keeps PAPER blocked until
the full catalog refresh finishes successfully. All per-contract fee, unit,
session, book/trade freshness, ledger and strategy gates remain in force.

## Futures PAPER risk policy

`FUTURES_PAPER.enabled` в текущем `config/settings.json` установлен в
`true`; `FUTURES_MARKET_DATA.automatic_start` и `auto_start_paper` также
включены. Это разрешает runtime автоматически проверять готовность и запускать
локальный PAPER worker после прогрева стратегии, но не обходит ни один
readiness gate и не включает реальные заявки. При старте процесса worker
остаётся disarmed, пока не выполнены все проверки.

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
После подключения к Finam runtime автоматически проходит discovery,
проверяет метаданные, точный торговый календарь, комиссии, единицы Order Flow,
свежесть потока, целостность ledger и прогрев стратегии. Только после
успешного прохождения всех обязательных проверок он запускает локальный
worker. Любой неизвестный или неподтверждённый обязательный параметр блокирует
PAPER; текущие пустые fee/unit/calendar mappings не следует обходить вручную.


## Futures exchange session calendars

`FUTURES_SESSIONS` is an optional exact-contract-symbol configuration map.
The runtime also refreshes dated schedules from the authenticated Finam
schedule endpoint for each exact instrument. No schedule is copied between
contracts or inferred from another provider.

Each profile requires `timezone`, a non-empty `source`, boolean `verified`,
and `weekly_sessions` keyed by weekday (Monday=0 … Sunday=6). Each session
contains `start`, `end` in local `HH:MM` and optional
`end_day_offset` (0 for same-day, 1 for an overnight session). A date in
`holidays` closes the session whose local start date is that date.
`special_sessions` replaces that weekday's schedule for the exact date; an
empty list means closed.

Calendar resolution is exact-symbol scoped. Missing, malformed, stale or
unrecognized Finam schedule data fails closed. Session types are not inferred
from weekday templates or from any external exchange timetable; only explicitly
accepted Finam trading intervals may open the entry gate.


### Futures PAPER execution profiles

`FUTURES_PAPER.execution_profiles` is an exact qualified-contract-symbol map.
The checked-in settings currently contain provisional calibration entries for
selected contracts; they are not verified exchange facts. Each enabled contract
requires an exact-symbol profile with:
`stop_distance_ticks` (positive integer), `slippage_ticks_per_side`
(non-negative explicit value), a non-empty `source`, and `verified: true`.
These are operator-confirmed PAPER model assumptions, not exchange facts.
Missing or unverified profiles block arming and starting the worker.


### Futures PAPER exit profiles

`FUTURES_PAPER.exit_profiles` is an exact qualified-contract-symbol map.
The checked-in entries are explicitly provisional and must remain visible as
calibration assumptions. Each selected contract requires a matching exit
profile with a source and a stop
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

The Futures console exposes a separate **Start 2-hour control** action once
the local PAPER worker is running. The worker starts automatically only after
the Finam readiness gates and strategy warm-up pass. The default parameters are stored in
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
в корневом `.env`. Пароль от личного кабинета Finam и Redis не требуются.

При запуске приложение авторизуется в Finam, обновляет каталог и спецификации
только по Finam Trade API, получает точные расписания Finam и запускает
read-only потоки `ORDER_BOOK` и `INSTRUMENT_TRADES` для выбранных
подтверждённых торгуемых RTSX-контрактов (не более 15). Каталог/спецификации
обновляются раз в 6 часов, расписания — раз в 5 минут; WebSocket и JWT
переподключаются автоматически. MOEX ISS используется только для чтения
биржевых тарифных полей выбранных контрактов; котировки, стакан и сделки
по-прежнему поступают исключительно из Finam.

`auto_start_paper` включён, но означает автоматическую проверку готовности,
а не безусловный запуск. PAPER worker запускается только после проверки
точных спецификаций, маржи, полного тарифа, Finam-календаря, подтверждённых
единиц book/trade, свежести потока, целостности SQLite ledger и прогрева
стратегии. Пока любое обязательное поле отсутствует или не подтверждено,
PAPER остаётся заблокированным. Все simulated orders/fills хранятся локально;
Finam не получает торговых заявок.

Все оперативные логи и Research journal находятся в `logs/futures/`.
TXT, JSONL и каждый новый SQLite shard ограничены 10 MiB. Состояние локального
PAPER ledger находится отдельно в `data/futures/paper_state.sqlite3`.
Для анализа передавайте файлы из `logs/futures/` и только при необходимости
отдельную копию PAPER state DB; никогда не передавайте `.env`, JWT или токен.


Redis не требуется для запуска Futures-приложения. Параметры Redis не размещаются в `config/settings.json` и не должны добавляться в `.env` для Futures. Они оставлены только как необязательные значения по умолчанию для отложенного Telegram/legacy storage контура.


## Futures PAPER exchange-fee source

`FUTURES_PAPER.exchange_fee_source` enables the read-only MOEX ISS FORTS fee metadata provider for the exact selected `SIH7@RTSX` and `CRH7@RTSX` contracts. It reads only `BUYSELLFEE`, `SCALPERFEE`, `NEGOTIATEDFEE`, `EXERCISEFEE`, and `IMTIME` from `securities`, plus `trade_session_date` and `seqnum` from `dataversion`. `IMTIME` is only the guarantee-margin calculation time and is retained for diagnostics; it is not used as a tariff update timestamp. It does not retrieve quotes, order books, or trades; Finam remains the only market-data provider.

`BUYSELLFEE` is used as the conservative exchange fee for simulated taker fills. Non-addressed maker fills use zero MOEX transaction fee, while the Finam turnover commission still applies. `SCALPERFEE` is recorded for diagnostics but not automatically applied until its position-reduction rules are validated against the active tariff. Addressed-trade and contract-exercise fees are recorded but are not charged to ordinary non-addressed open/close fills.

The MOEX fee schedule is valid only for its published trading-session date. Freshness is based on a live ISS response, a valid `dataversion.seqnum`, and exact `trade_session_date`; it is not inferred from `IMTIME`. Missing, invalid, future-dated, or session-mismatched rows remain a PAPER blocker; refresh never invents a rate and never changes the configured Finam broker rate.

## Доступ к веб-интерфейсу из локальной сети

Параметр `APP_HOST` в `config/settings.json` по умолчанию установлен в
`0.0.0.0`: веб-сервер принимает подключения на сетевых интерфейсах компьютера.
Порт задаётся параметром `APP_PORT` (сейчас `5813`). Для открытия интерфейса
с телефона или другого устройства подключитесь к той же локальной сети и
перейдите по адресу `http://<локальный-IP-компьютера>:5813`.

Локальный IP можно посмотреть в настройках сети компьютера (IPv4) или командой
`ipconfig` в Windows. Если страница не открывается, разрешите входящие TCP-
подключения к порту 5813 в брандмауэре Windows только для частной сети.
Не создавайте проброс порта на роутере и не публикуйте интерфейс в интернете.

**Важно:** привязка к `0.0.0.0` делает веб-интерфейс доступным другим
устройствам локальной сети. Используйте доверенную сеть; не подключайтесь к
небезопасным публичным Wi-Fi. Этот режим сам по себе не добавляет
аутентификацию к веб-интерфейсу.
