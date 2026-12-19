# Мониторинг ТПУ. Сборка для приёмки по ТЗ v3

Основой служит main после Н1–Н4, коммит 000f2ef. Расширение А1–А6
добавляет миграцию 007, метрики API, серверные показатели, панели и
предупреждения. Проверки и очередь ОКО работают независимо от визуализации.
Внешние сервисы для демонстрации не нужны. Результаты стенда не подтверждают
работу на узлах ТПУ или приём в действующем ОКО.

## Запуск и доступ

Нужны Docker с Compose v2, Bash, Python 3.12 и свободные локальные порты
18080, 18081 и 3000. Выполняйте команды из корня проекта. При работе с готовым
архивом сначала выполните команды из START_HERE.txt и добавляйте к up флаг
`--offline`. Для запуска из исходного кода достаточно следующих команд.

```bash
stand() { bash scripts/demo_observability.sh "$@"; }
stand up
stand ps
stand verify
stand check
```

При первом запуске дождитесь двух проверок обеих служб. С интервалом 60 с это
занимает чуть больше минуты. `stand up --fast` меняет только период HTTP на 10 с.
Обычный scheduler в этом проекте выключен. Тестовый сервер и планировщик Н4
работают на loopback внутри demo-scheduler. У каждого профиля свой том SQLite.

* В [Grafana](http://127.0.0.1:3000) войдите как viewer. Пароль находится
  в `.observe/pilot/secrets/viewer`. Изменения панелей проходят через Git.
  Часовой пояс Asia/Tomsk, исходные времена в UTC.
* [API](http://127.0.0.1:18080/docs) сохраняет /health, /openapi.json,
  /api/v1/resources, /api/v1/resources/{resource_id}/status и /checks для того
  же ресурса. Токен для GET /api/v1/statuses находится в файле secrets/read
  профиля. У /metrics отдельный секрет. Методы ресурсов остаются внутренними.
* Мониторинг опрашивает portal-http и portal-tcp. Группа portal связана с
  web-01 через config/observability.yaml. Node Exporter показывает Linux-среду
  Docker. Источник пользовательских запросов по умолчанию отсутствует.
  Подключение утверждённых узлов описано в [реестре целей](ops/prometheus/targets/README.md).
* Prometheus опрашивает API и экспортёр раз в 30 с, хранит историю 30 суток.
  Grafana обращается к нему по внутреннему адресу. Предупреждения видны
  на панели «Работа мониторинга». Отправка уведомлений в MAX и ОКО выключена.
* В DEV Sender подключается только к mock-api. Не копируйте каталог .observe
  между машинами. Не публикуйте пароли, полный вывод Compose и данные рабочих
  систем. Тома Grafana и исходные секреты профиля сохраняйте вместе.

## Управление испытаниями

Используйте функцию stand из примера запуска. До каждого опыта проверьте
`stand status` и исходное UP. После опыта верните штатный режим через
`stand set ok`, `stand receiver accept` и при необходимости `stand resume`.

| Сценарий | Действия и критерий |
| --- | --- |
| П1 | `stand set unavailable --count 2` оставляет UP. Дождитесь успешной пробы. После `stand set unavailable --count 3` получите DOWN только у HTTP, после двух ответов 200 вернётся UP. |
| П2 | `stand set content --count 3` даёт три ошибки content при HTTP 200. TCP остаётся UP. В `stand receiver history` проверьте два перехода отдельно от HEARTBEAT. |
| П3 | `stand set slow --delay-seconds 2.5`. Для p95 нужны 20 успешных измерений за час. После 10 минут превышения порога проверьте предупреждение и UP. Контроль сдвига на сутки входит в `stand check`. |
| П4 | `stand pause` на срок больше пяти минут, затем `stand resume`. Данные должны устареть без нового DOWN. Отдельно проверьте разрыв на графике узла через `stand stop node-exporter` и `stand start node-exporter`. |
| П5 | `stand receiver fail`, затем `stand set unavailable --count 3`. В `stand outbox` найдите PENDING. Выполните `stand receiver accept`, сравните ID и ответы 503 и 202 через `stand receiver history`. Журналы доступны через `stand logs`. |
| П6 | Используйте два отдельных профиля из примера ниже. Сравните accepted и persisted, ошибки и блокировки SQLite. Для сборщика проверьте p95 выдачи до 500 мс. |
| П7 | `stand verify` проверяет разделение токенов. При `stand set slow --delay-seconds 4` дождитесь in_flight в `stand status` и выполните `stand import fast` с обычного расписания. Повторный импорт не меняет версию. Возврат через `stand import normal`. |
| П8 | `stand stop grafana` и `stand stop prometheus`, затем длительный сбой П1. Проверьте доставку DOWN и UP. Выполните `stand start prometheus` и `stand start grafana`. История проверок должна сохраниться, на графике будет разрыв. |

Перед сменой профиля остановите текущий проект, чтобы освободить порты.
Пример двух 30-минутных прогонов на 20 ресурсах с интервалом 60 с

```bash
stand down
for profile in load-off load-on; do
    export TPU_DEMO_PROFILE="$profile"
    stand up --offline
    stand verify
    stand load 1800
    stand down
done
unset TPU_DEMO_PROFILE
```

Для проверки отката на работающем пилоте используйте `stand rollback`.
Команда отключает сбор и останавливает дополнительные сервисы, сохраняя данные.
Для восстановления запустите `stand up --offline`. Для остановки без удаления
томов используйте `stand down`.

## Воспроизведение сборки

В репозитории выполните `python -m pytest -q -rs` и
`bash scripts/package_observability.sh`. Архивы в release-observe относятся
к одному коммиту. Проверки выражений дашбордов запускаются отдельно

```bash
python tests/test_grafana_dashboards.py | docker run --rm -i --network none \
  --entrypoint /bin/promtool prom/prometheus:v3.5.1 test rules /dev/stdin
```

В протоколе укажите ревизию, платформу, версии образов, времена в UTC,
подключённые источники и фактические результаты. Первоначальные пороги
и интервалы подлежат уточнению по итогам недели наблюдений.
