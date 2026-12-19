
# Мониторинг ресурсов ТПУ

Для демонстрации Grafana и Prometheus по ТЗ v3 см. [запуск и сценарии П1–П8](SPEC.md).
Обычный запуск мониторинга не включает это расширение.

Сервис автоматического мониторинга доступности сетевых ресурсов
Томского политехнического университета.

Проект предназначен для периодических HTTP/HTTPS- и TCP-проверок,
хранения истории состояний, получения конфигураций ресурсов
и передачи событий во внешнюю информационную систему ОКО.

## 1. Технологический стек

- Python 3.12
- FastAPI
- Pydantic v2
- SQLAlchemy 2 / SQLite
- Alembic
- asyncio
- httpx / httpcore
- Docker Compose
- pytest / pytest-asyncio
- GitHub Actions

## 2. Основные возможности

- Загрузка ресурсов из YAML и JSON.
- Валидация и версионирование конфигураций.
- HTTP/HTTPS- и TCP-проверки.
- Асинхронный планировщик.
- Ограничение количества параллельных проверок.
- Определение состояний UNKNOWN, UP и DOWN.
- Хранение истории проверок и переходов состояния.
- Автоматическое формирование STATUS_CHANGED и HEARTBEAT.
- Надёжная очередь исходящих событий Outbox.
- Повторная доставка при временных ошибках.
- REST API для получения информации о ресурсах.
- Защищённый API текущих статусов.
- Интеграция с тестовым Entity API ТПУ.
- Приём событий Oracle Sync через Inbox.
- Фоновая обработка Oracle Sync.
- Docker-развёртывание.
- Автоматическое и нагрузочное тестирование.

Интеграция с реальной инфраструктурой ТПУ и ОКО требует
согласования контрактов, адресов, сетевой политики и доступов.

## 3. Архитектура

```mermaid
flowchart TD
    TPU["ТПУ / Oracle Sync"] --> API["FastAPI"]
    ENTITY["Entity API"] --> IMPORT["Entity Sync / Mapper"]

    API --> INBOX["SQLite Inbox"]
    INBOX --> ORACLE["Oracle Inbox Worker"]

    ORACLE --> DB["SQLite"]
    IMPORT --> DB

    DB --> SCHEDULER["ResourceScheduler"]
    SCHEDULER --> CHECKERS["HTTP / TCP"]
    CHECKERS --> STATUS["Обработка результата"]
    STATUS --> DB

    DB --> HEARTBEAT["HeartbeatWorker"]
    HEARTBEAT --> OUTBOX["SQLite Outbox"]
    STATUS --> OUTBOX

    OUTBOX --> SENDER["OutboxSenderWorker"]
    SENDER --> OKO["ОКО / Mock API"]

    DB --> API
    API --> PULL["Внешние клиенты GET API"]
```

Один resource_id соответствует одной проверяемой службе
и одному типу проверки.

Сетевые операции выполняются вне транзакций SQLite.
Запись результатов, обновление статуса и формирование
STATUS_CHANGED выполняются атомарно.

## 4. Структура репозитория

| Каталог | Назначение |
|---|---|
| app/ | FastAPI, настройки, авторизация |
| checks/ | Сетевые проверки, Scheduler, HEARTBEAT |
| services/ | Бизнес-логика и обработчики очередей |
| integrations/tpu/ | Entity API и Oracle Sync |
| integrations/oko/ | Контракт исходящих событий |
| shared/ | Общие Pydantic-модели |
| db/ | Работа с SQLite и транзакциями |
| migrations/ | Миграции Alembic |
| config/ | Настройки интеграций и маппинга |
| mock_api/ | Тестовый получатель событий |
| mock_entity_api/ | Тестовый Entity API |
| scripts/ | Запуск компонентов и тестовые сценарии |
| tests/ | Автоматические тесты |
| .github/workflows/ | Автоматические проверки |

## 5. База данных

В проекте используется SQLite с SQLAlchemy Core.

После применения миграций 001–005 создаются 11 предметных таблиц.

| Таблица | Назначение |
|---|---|
| resources | Основные сведения о ресурсах |
| resource_config_versions | Версии конфигураций |
| http_expected_ranges | Допустимые HTTP-коды |
| resource_states | Текущее состояние ресурса |
| check_results | История проверок |
| status_transitions | История изменений статуса |
| outbox_events | Очередь исходящих событий |
| delivery_attempts | История попыток доставки |
| inbox_events | Входящие события Oracle Sync |
| resource_source_mappings | Связь ресурсов с внешним источником |
| resource_source_sequences | Контроль последовательности событий |

Дополнительно Alembic использует служебную таблицу alembic_version.

Актуальная ревизия миграций:

    005_source_sequence

Основные механизмы целостности:

- Внешние ключи.
- UNIQUE и CHECK-ограничения.
- Атомарные транзакции.
- BEGIN IMMEDIATE для записи.
- Контроль принадлежности версии конфигурации ресурсу.
- Защита от устаревших результатов проверок.
- Неизменяемость JSON исходящего события.

В resource_states хранится транзакционно поддерживаемое
текущее состояние для быстрого чтения.

JSON в Outbox является неизменяемым снимком события.
Это намеренное дублирование данных, необходимое для повторной
доставки независимо от последующих изменений ресурса.

На рабочей базе необходимо применять миграции Alembic,
а не пересоздавать таблицы из schema.sql.

## 6. Правила определения статуса

| Статус | Описание |
|---|---|
| UNKNOWN | Доступность ещё не подтверждена |
| UP | Ресурс признан доступным |
| DOWN | Ресурс признан недоступным |

По умолчанию:

- 2 последовательные успешные проверки переводят ресурс в UP.
- 3 последовательные неуспешные проверки переводят ресурс в DOWN.
- Интервал HEARTBEAT составляет 300 секунд.

Пороги и интервалы настраиваются отдельно для каждого ресурса.

Если конфигурация изменилась во время выполнения проверки,
результат старой версии отклоняется.

Запрещённая сетевой политикой проверка не считается
подтверждением недоступности ресурса.

## 7. Передача событий

Поддерживаются два вида событий:

- STATUS_CHANGED — первое подтверждение статуса или его изменение.
- HEARTBEAT — периодическая передача текущего состояния.

Отдельный `HeartbeatWorker` ставит HEARTBEAT в Outbox только для активных
ресурсов с результатом проверки текущей версии конфигурации. Интервал
задаётся в `heartbeat_interval_seconds`. Поле `checked_at` сохраняет время
последней проверки. По нему ОКО оценивает свежесть данных даже при
задержке доставки.

Исходящий JSON содержит ровно девять полей:

```json
{
    "event_id": "37253074-ee80-437b-9aa1-5344fd057956",
    "event_type": "STATUS_CHANGED",
    "resource_id": "demo-service",
    "resource_name": "Демонстрационный сервис",
    "status": "UP",
    "check_type": "HTTP",
    "checked_at": "2026-11-29T10:00:00.000000Z",
    "response_time_ms": 25.0,
    "error": null
}
```

Максимальный размер события — 16 КиБ.

Дата и время передаются в UTC.

### Повторная доставка

| Результат HTTP | Действие |
|---|---|
| 200 / 202 | SENT |
| 429 | Повторная доставка |
| 5xx | Повторная доставка |
| Сетевая ошибка | Повторная доставка |
| Остальные ответы | FAILED |

Для HTTP 429 учитывается корректный Retry-After.

При обычных временных ошибках задержка увеличивается:
2, 4, 8, 16, 32, 64, 128, 256 секунд.
В текущем алгоритме максимальная обычная задержка
составляет 256 секунд.

Система использует модель доставки at-least-once.

Получатель должен обеспечивать идемпотентность по event_id.
Гарантия exactly-once не предоставляется.

Mock API хранит принятые event_id в памяти процесса.
Для реального получателя требуется постоянное хранилище
идентификаторов обработанных событий.

### Диагностика Sender и Outbox

В запущенном проекте откройте логи сервиса `sender` с тем же именем проекта
и набором файлов Compose, что при запуске. Для рабочего варианта с A31
используйте команду

```bash
docker compose -f compose.yaml -f compose.heartbeat.yaml logs --tail=100 sender
```

Sender сообщает о запуске и остановке. После записи попытки в SQLite
он выводит `outcome` (SENT, PENDING или FAILED), `http_status` и
`network_error`. При сетевой ошибке виден только тип исключения.
Знак `-` означает, что значения нет.

```text
Sender outcome=PENDING http_status=503 network_error=-
Outbox PENDING=3 FAILED=1 SENT=27 oldest_pending_seconds=332
Outbox нет успешных доставок no_success_seconds=310
```

Сводка появляется при запуске и затем раз в минуту при очередном проходе.
Возраст старейшего PENDING отсчитывается от создания записи в Outbox.
Если есть PENDING или FAILED, Sender предупреждает через 300 секунд без
успешной доставки. Отсчёт начинается с появления самого старого
неотправленного события или последнего успеха, если он был позже.
Перезапуск сохраняет отсчёт. Пустая очередь предупреждений не вызывает.

При росте PENDING проверьте доступность получателя и ответы 429 и 5xx.
Для FAILED проверьте HTTP-код. При 400 проверьте данные, при 401 — токен,
при 409 — соответствие `event_id` исходному JSON. Исправьте причину до
ручной переотправки. Не меняйте сохранённый JSON и идентификатор события.

## 8. REST API

| Метод | URL | Назначение |
|---|---|---|
| GET | /health | Доступность API |
| GET | /api/v1/resources | Список ресурсов |
| GET | /api/v1/resources/{resource_id} | Конфигурация ресурса |
| GET | /api/v1/resources/{resource_id}/status | Статус ресурса |
| GET | /api/v1/resources/{resource_id}/checks | История проверок |
| GET | /api/v1/statuses | Защищённый список статусов |
| POST | /api/v1/integrations/tpu/resource-events | Oracle Sync Inbox |

Swagger доступен по адресу /docs.

### Чтение статусов через Pull API

Основной канал ОКО — Push. Для первичной загрузки и сверки клиент может
запросить статусы по HTTPS. Опрос реализует команда ОКО.

```http
GET /api/v1/statuses?limit=50&offset=0
Authorization: Bearer <READ_TOKEN>
```

Для чтения задайте в API `MONITORING_READ_TOKEN`. Используйте разные
секреты для Pull, отправки событий (`MONITORING_EVENT_TOKEN`) и входящего
Oracle Sync (`MONITORING_TPU_SYNC_TOKEN`). Неверный или пропущенный
Bearer даёт HTTP 401. API возвращает 503, если токен чтения отсутствует,
некорректен или совпадает с другим доступным процессу секретом интеграции.
При раздельном запуске проверьте уникальность секретов при их выдаче.

Ответ содержит `items`, `limit`, `offset` и `has_more`. В каждом элементе
ровно семь полей — `resource_id`, `resource_name`, `check_type`, `status`,
`active`, `checked_at` и `status_changed_at`. Список отсортирован по
`resource_id` и включает отключённые ресурсы. Начните с `offset=0`.
Пока `has_more=true`, увеличивайте `offset` на `limit` (1–100, по умолчанию 50).
[Пример ответа и коды ошибок](doc.md#52-get-apiv1statuses) приведены в контракте.

В ответе нет полей с сетевой целью, IP или текстом ошибки. Методы
`/api/v1/resources` и их подмаршруты могут раскрывать конфигурацию
и не проверяют Bearer. Не публикуйте их без отдельной защиты.

### Проверка ErpQueue и API статусов в DEV и PROD

Внешняя оболочка ErpQueue и событие Oracle Sync имеют разные схемы.
В тесте `POST /api/v1/integrations/tpu/resource-events` получает
небольшое сообщение ErpQueue с верным токеном Oracle Sync и возвращает
HTTP 422. Запросы свыше 64 КиБ отклоняются раньше с HTTP 413.
Тесты сравнивают ответы `GET /api/v1/statuses` до и после отказа
и проверяют, что в Inbox, истории переходов и Outbox нет новых записей.
Используются тестовые токены и временная SQLite.

Команда для запуска из корня проекта

```bash
python -m pytest -q -rs tests/test_tpu_config.py tests/test_erp_queue_models.py tests/test_tpu_environment.py tests/test_artemiy_integrations.py
```

Для проверки итоговых настроек нужен `docker compose config`.
Контейнеры не запускаются. Тесты проверяют `api` и `oracle-worker`
в базовом Compose, с HEARTBEAT, с Oracle Lab и с обоими дополнениями.
При отсутствии переменной ожидается `dev`, явно заданные `dev` и `prod`
сохраняются. Пустое значение и `stage` должны вызвать ошибку настроек.
Если Docker Compose недоступен, pytest укажет пропущенные проверки.

## 9. Установка в Windows

Из корня репозитория:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Проверка:

```powershell
python --version
python -m pytest -q
```

Если активация окружения запрещена PowerShell,
можно использовать .venv\Scripts\python.exe напрямую.

## 10. Установка в Linux

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pytest -q
```

## 11. Миграции

Пример создания отдельной демонстрационной базы в PowerShell:

```powershell
$env:MONITORING_DATABASE_URL = "sqlite:///demo.sqlite"
python -m alembic upgrade head
python -m alembic current
```

В Linux:

```bash
export MONITORING_DATABASE_URL=sqlite:///demo.sqlite
python -m alembic upgrade head
python -m alembic current
```

Перед обновлением рабочей SQLite необходимо создать
согласованную резервную копию.

Не использовать демонстрационные команды на рабочей базе.

## 12. Загрузка ресурсов

Импорт выполняется из YAML или JSON.

Пример структуры файла:

```yaml
resources:
  - id: demo-service
    name: Демонстрационный ресурс
    target: https://example.org/health
    check_type: HTTP
    active: false
    interval_seconds: 60
    timeout_seconds: 5
    up_after: 2
    down_after: 3
    heartbeat_interval_seconds: 300
```

Здесь ресурс намеренно отключён.
Адрес приведён только для примера структуры конфигурации.

Команда импорта в подготовленную демонстрационную SQLite:

```bash
python -m scripts.import_resources --config resources.yaml --database demo.sqlite
```

Повторная загрузка неизменённой конфигурации
не должна создавать лишние версии.

## 13. Docker Compose

Основной compose.yaml содержит:

- migrate
- api
- sender
- scheduler
- oracle-worker (отдельный профиль oracle-lab)

Для рабочего запуска обязательно подключите `compose.heartbeat.yaml`.
Сервис `heartbeat` использует общую SQLite в томе `monitoring-data`.
Эта конфигурация задаёт запуск `heartbeat` до старта `sender`.

**Перед запуском проверьте версию Compose.** До [A31](https://github.com/oliivvs/monitoring_resources_tpu-/pull/50)
базовый файл направляет события в Mock API даже при заданном URL ОКО.
В этой версии используйте только тестовые секреты. С A31 для ОКО нужны
`compose.yaml` и `compose.heartbeat.yaml`, а для локальной проверки
дополнительно подключите `compose.mock.yaml` с отдельным тестовым токеном.

Oracle Worker по умолчанию выключен.

### Доставка событий в ОКО

Для рабочего запуска задайте переменные в защищённом окружении или в
исключённом из Git файле `.env`.

- `MONITORING_EVENT_POST_URL` — конечный адрес
  `https://<домен-ОКО>/api/v1/status/events` на порту 443, без параметров,
  фрагмента и учётных данных. Sender проверяет сертификат TLS и не следует
  перенаправлениям.
- `MONITORING_EVENT_TOKEN` — согласованный с ОКО секрет для Bearer.
  Для Pull и Oracle Sync используйте отдельные секреты.
- `MONITORING_EVENT_TIMEOUT_SECONDS` — таймаут HTTP в секундах, больше 0
  и до 60 включительно. По умолчанию 5.

Запустите из корня проекта в PowerShell после согласования адреса и секрета.

```powershell
$files = '-f','compose.yaml','-f','compose.heartbeat.yaml'
docker compose @files config --quiet
docker compose @files up -d --build api scheduler heartbeat sender
docker compose @files ps
```

Compose проверяет наличие URL и токена, Sender проверяет значения до
обращения к очереди. API, scheduler, heartbeat и sender используют одну
SQLite `/data/monitoring.db` в томе `monitoring-data`. Базовый Compose
задаёт `MONITORING_EVENT_MODE=oko` независимо от `MONITORING_TPU_ENVIRONMENT`.
Локальный получатель подключается только через `compose.mock.yaml`.

### Окружение ТПУ

API и обработчик Oracle (`oracle-worker`) получают один и тот же контур
из общего блока `x-tpu-environment` в `compose.yaml`. Для локальной работы
можно добавить в `.env` строку

```dotenv
MONITORING_TPU_ENVIRONMENT=dev
```

Для рабочего контура укажите `prod`. Если переменная отсутствует, приложение
использует `dev`. Пустое значение, другой регистр или неизвестный контур
останавливают запуск. Переменная процесса имеет приоритет над `.env`.

Контур доступен в `AppSettings.tpu_environment`. Адреса сервисов, токены
и путь к базе задаются отдельно. Смена контура их не меняет.

### Разбор сообщений ErpQueue

`ErpQueueAdapter` получает контур из настроек приложения и принимает
байты внешнего JSON в UTF-8. Локальный пример для `dev` можно запустить
из корня проекта с настройкой выше.

```python
import base64
import json

from app.config import AppSettings
from integrations.tpu.erp_queue_adapter import ErpQueueAdapter

adapter = ErpQueueAdapter(environment=AppSettings().tpu_environment)
raw = json.dumps({
    "queueName": "resources",
    "type": "server",
    "kontur": "dev",
    "action": 3,
    "payloadType": "application/json",
    "payload": base64.b64encode(b'{"id":42}').decode("ascii"),
}).encode("utf-8")
message = adapter.decode_message(raw)
assert message.action == "UPDATE"
assert message.payload["id"] == 42
```

Адаптер проверяет размер внешнего сообщения (до 512 КБ), JSON и шесть
обязательных полей. Допустимы `INSERT` (1), `DELETE` (2) и `UPDATE` (3).
При несовпадении `kontur` с окружением приложения проверка завершается
с `TpuEnvironmentMismatch` до разбора Base64.

Декодер принимает `json` и `application/json`. После строгого декодирования
Base64 допускается до 256 КБ UTF-8 с объектом или массивом JSON.
В обоих документах JSON допускается до 128 уровней вложенных объектов
и массивов, включая корневой уровень.
Ошибки оболочки имеют тип `ErpQueueMessageError`, ошибки содержимого
наследуют `ErpQueueDecodeError`. Не записывайте входные данные в логи.

Адаптер возвращает `DecodedErpQueueMessage` с исходными метаданными
и названием операции. Вложенные объекты доступны только для чтения,
массивы представлены кортежами. Подключение к очереди, запись в БД
и изменение статусов в адаптер не входят. Если у сущности есть GUID,
обработчик ищет ресурс по GUID, типу источника и проверенному контуру.
Для проверки полей идентификатора передайте обычную копию объекта
в `GuidSchema.model_validate(dict(guid_data))`. Пример поиска приведён
в [разделе 17](NIKITA_DEVELOPMENT.md#17-внешние-идентификаторы-тпу-n35).

### Проверка поиска по GUID после разбора ErpQueue

Адаптер и подключение к БД используют контур из
`AppSettings.tpu_environment`. Адаптер отклоняет чужую оболочку
с ошибкой `TpuEnvironmentMismatch`. Если контур оболочки верен,
но у вложенного идентификатора другой `kontur`, сервис поиска
выбрасывает `ExternalIdEnvironmentMismatch` до обращения к таблице.
В поиск передают именно `kontur` идентификатора, чтобы проверить
его независимо от оболочки.

Для сквозной проверки выполните команду из корня проекта.

```bash
python -m pytest -q tests/test_erp_queue_guid_integration.py
```

Тесты создают временную SQLite с миграциями Alembic. Один GUID
связан с разными ресурсами в зависимости от типа источника и контура.
Если привязка есть только в другом контуре, поиск возвращает `None`.
В тестовом сообщении `payload` содержит один объект `GuidSchema`.
Формат данных конкретной сущности ТПУ согласуется отдельно.

### Локальный демонстрационный запуск

Выполнять в отдельной тестовой среде без рабочих
контейнеров и производственных секретов.

Compose подставляет переменные каждого файла до объединения. Поэтому в
отдельном терминале PowerShell задайте заглушки для обязательных URL и
токена базового файла. В режиме `mock` Sender отправляет события только на
`http://mock-api:8001/api/v1/status/events`. Оба контейнера получают
общий тестовый секрет из `MONITORING_MOCK_EVENT_TOKEN`.

```powershell
$project = "tpu-demo-" + [guid]::NewGuid().ToString("N").Substring(0,8)
$files = '-p',$project,'-f','compose.yaml','-f','compose.heartbeat.yaml','-f','compose.mock.yaml'

$env:MONITORING_EVENT_POST_URL = 'https://oko.example.invalid/api/v1/status/events'
$env:MONITORING_EVENT_TOKEN = 'unused-in-mock'
$env:MONITORING_MOCK_EVENT_TOKEN = [guid]::NewGuid().ToString("N")
$env:MONITORING_READ_TOKEN = [guid]::NewGuid().ToString("N")
$env:MONITORING_TPU_SYNC_TOKEN = [guid]::NewGuid().ToString("N")

$env:MONITORING_ALLOWED_HOSTS = ""
$env:MONITORING_ALLOWED_PORTS = ""
$env:MONITORING_ORACLE_ENABLED = "false"

docker compose @files config --quiet
docker compose @files up -d --build api mock-api sender scheduler heartbeat
docker compose @files ps
```

API мониторинга:

    http://127.0.0.1:18080/health
    http://127.0.0.1:18080/docs

Mock API:

    http://127.0.0.1:18081/health

SQLite расположена внутри Docker-тома monitoring-data.

Тестовый проект использует отдельный том с префиксом
имени Compose-проекта, но стандартные образы и порты
могут конфликтовать с другими развёртываниями.

Просмотр логов:

```powershell
docker compose @files logs --tail=100
```

Остановка с сохранением данных:

```powershell
docker compose @files down
```

Команда down --volumes удаляет SQLite вместе с томом.
На рабочем проекте её использовать нельзя.

После демонстрации следует закрыть тестовый терминал,
чтобы не использовать демонстрационные токены в других задачах.

## 14. Безопасность

- Исходящие проверки запрещены без явного allowlist.
- Разрешаются только согласованные хосты и порты.
- Проверяется допустимость разрешённых DNS-адресов.
- Используется DNS pinning.
- HTTP-редиректы автоматически не выполняются.
- TLS-проверку нельзя отключать.
- Токены и чувствительные URL не должны попадать в логи.
- Production-доступы не сохраняются в Git.
- Loopback разрешается только в контролируемых локальных тестах.

Сетевая политика приложения не заменяет egress firewall,
защиту входящего API и сетевую изоляцию.

Лабораторный compose.oracle-lab.yaml предназначен
для проверки HTTPS Snapshot и не является готовой
конфигурацией промышленного развёртывания.

## 15. Тестирование

### Локальная приёмка доставки в ОКО

Из корня проекта в активном окружении Python запустите

```bash
python -m pytest -q -rs tests/test_sender_https.py tests/test_sender_mock_integration.py
```

Для двух HTTPS-тестов нужен `openssl` в PATH.
При отсутствии команды pytest отмечает эти тесты как пропущенные.
Внешний домен, рабочие токены и Docker для этого запуска не нужны.

| Сценарий § 9 | Что проверяется локально |
|---|---|
| 1 | Штатный клиент Sender проверяет сертификат до отправки POST. После добавления временного сертификата в доверенные для теста клиент получает 202 или 307. При 307 второго запроса нет. |
| 2–3, 14 | Mock API сохраняет событие и отвечает 202. При потере подтверждения Sender сохраняет PENDING. После повторного открытия SQLite другой экземпляр отправляет те же байты и `event_id`, получает 200 duplicate и записывает SENT. Для HTTP и TCP сверяются `resource_id` и `monitoring_ref` из учебного реестра. |
| 4 | Отдельный запрос с изменённой копией события даёт 409. Если у получателя уже есть другие данные с таким ID, Sender записывает FAILED. Исходный JSON в Outbox сохраняется. |
| 5–6 | Неверный токен отправителя даёт 401 и FAILED. При отсутствии токена у получателя ответ 503 оставляет событие в PENDING. После восстановления настроек повтор завершается 202. |

HTTPS-тест проверяет обращение к порту 443 и подключает сокет к свободному
порту на `127.0.0.1`. Ключ и сертификат создаются во временной папке.
Сценарии Mock API используют приложение FastAPI в памяти и временную SQLite.
Доступность реального адреса, сохранение событий и привязку в каталоге ОКО
проверяют отдельно на [согласованном стенде](docs/INTEGRATION_OKO.md).

### Регрессионные проверки

Схема ErpQueue, декодер, адаптер и проверка окружения

```bash
python -m pytest -q tests/test_erp_queue_models.py tests/test_erp_queue_decoder.py tests/test_erp_queue_adapter.py tests/test_tpu_environment.py tests/test_tpu_config.py
```

Полная локальная регрессия:

```bash
python -m pytest -q
python -m scripts.local_smoke
python -m scripts.demo_artemiy
python -m scripts.heartbeat_e2e
```

Комплексная проверка в Windows:

```powershell
.\scripts\test_full_project.ps1
```

Комплексная проверка в Linux:

```bash
bash scripts/test_full_project.sh
```

Нагрузочная проверка:

```bash
python -m scripts.n33_load_test --resources 100 --concurrency 5 --timeout 120
```

Более подробные инструкции находятся в NIKITA_DEVELOPMENT.md.

## 16. Автоматические проверки

GitHub Actions выполняет проверки Python, pytest,
локального HTTP, Oracle Sync, HEARTBEAT, миграций SQLite
и конфигурации Docker Compose.

Дополнительные проверки реального Docker E2E,
сохранности данных, длительного отказа ОКО и конкурентной
работы компонентов подготовлены отдельными Pull Request.

Их необходимо объединить и повторно проверить
в составе общей основной ветки.

## 17. Текущее состояние проекта

Подтверждённое состояние на 29.11.2026:

- Основная ветка: коммит 46e7522.
- Автоматическая регрессия: 478 успешных тестов.
- Версия миграции: 005_source_sequence.
- Нагрузочный сценарий N33 находится в main.
- PR N29–N32 прошли проверки в отдельных ветках,
  но на указанную дату ещё не объединены.

Подтверждённые результаты CI:

https://github.com/oliivvs/monitoring_resources_tpu-/actions/runs/46284689540

Результаты крупных нагрузочных запусков должны быть
зафиксированы отдельно. Указание поддержки сценариев
до 1000 ресурсов не означает, что такая производительность
уже подтверждена в реальной инфраструктуре.

## 18. Перед промышленной эксплуатацией

Необходимо:

- Согласовать реальные контракты Entity API и Oracle Sync.
- Получить разрешённые адреса и доступы.
- Согласовать HTTPS и токены ОКО.
- Настроить входящую и исходящую сетевую защиту.
- Определить ожидаемое количество ресурсов.
- Утвердить требования к производительности.
- Проверить резервное копирование и восстановление SQLite.
- Проверить интеграцию на согласованном стенде.
- Провести итоговую приёмку по техническому заданию.

Текущая версия представляет собой работающую локальную
реализацию мониторинга и интеграционные сценарии,
а не подтверждённое промышленное развёртывание.

## 19. Документация

- NIKITA_DEVELOPMENT.md — разработка, тестирование и приёмка.
- doc.md — проект внешнего интеграционного контракта;
  отдельные сведения требуют актуализации.

Историческое описание архитектуры и обоснование схемы БД:

https://github.com/oliivvs/monitoring_resources_tpu-/blob/46e75220c0c85412e52335210899e2e658aad8de/README.md
