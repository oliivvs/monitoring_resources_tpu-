# Цели Prometheus

Скрипт стенда создаёт закрытый каталог `.observe/pilot/targets`. В контейнере он
монтируется поверх этого каталога только для чтения. Не добавляйте рабочие адреса
в Git. Метку env задаёт генератор из MONITORING_TPU_ENVIRONMENT.

В профиле pilot источник web-01 — контейнер Node Exporter. CPU и память относятся
к Linux-среде Docker, файловая система и интерфейсы — к контейнеру. Нет доступа
к PID, корневому каталогу macOS или узлам ТПУ. Остановка через
`bash scripts/demo_observability.sh stop node-exporter`, возобновление через
`bash scripts/demo_observability.sh start node-exporter`.

Для согласованных Linux-узлов ограничьте доступ к TCP 9100 сетью сборщика.
В закрытом JSON перечислите узлы и только рабочие диски, интерфейсы и разделы.
Укажите такой же host_id в реестре связей. Учебный пример

```json
{"nodes":[{"host_id":"web-01","address":"node.example.invalid:9100",
"disks":["sda"],"interfaces":["eth0"],"mounts":["/"]}],"apps":[]}
```

```bash
export MONITORING_TPU_ENVIRONMENT=prod TPU_OBSERVE_STATE=./.observe/external
python3 -m scripts.observability_config targets external --inventory /path/to/private.json
```

Для отдельного контура предоставьте собственные файлы secrets/metrics и
secrets/grafana_admin в TPU_OBSERVE_STATE и настройте MONITORING_OBSERVABILITY_FILE.
Перезапустите Prometheus после изменения перечня. Проверьте соответствие данных
ОС на каждом хосте. Рабочий доступ к Grafana предоставляют через HTTPS с ролью Viewer.
DEV-скрипт не используется для внешних узлов.

Если уже есть единая точка подсчёта запросов, добавьте в apps по записи
`{"service_id":"portal","address":"proxy.example.invalid:9101"}` на службу.
Контракт источника — один счётчик http_requests_total на пару code и traffic,
с меткой traffic="user" для запросов пользователей. Реплики одной точки подсчёта указывают в списке
`replicas` той же записи. У каждого экземпляра свой счётчик. Перед публикацией исключите пользовательские
идентификаторы и служебные пробы. При пустом списке задание app не создаётся.
