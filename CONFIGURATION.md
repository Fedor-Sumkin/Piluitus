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
