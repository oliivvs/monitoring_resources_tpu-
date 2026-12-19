#!/usr/bin/env bash
# Изолированный DEV. Не загружаем рабочий .env и не меняем основной проект Compose.
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
profile=${TPU_DEMO_PROFILE:-pilot}
case "$profile" in pilot|load-on|load-off) ;; *) echo "Неизвестный профиль" >&2; exit 2;; esac
action=${1:-help}
if [[ $# -gt 0 ]]; then shift; fi
state=".observe/$profile"
export TPU_OBSERVE_STATE="./$state"
export TPU_MONITORING_IMAGE=tpu-monitoring:observe-v3
if [[ -f OBSERVE_REVISION ]]; then
    revision=$(cat OBSERVE_REVISION)
    [[ $revision =~ ^[a-f0-9]{7,40}$ ]] || exit 2
    export TPU_MONITORING_IMAGE="tpu-monitoring:observe-v3-$revision"
fi
unset MONITORING_EVENT_POST_URL MONITORING_EVENT_TOKEN MONITORING_MOCK_EVENT_TOKEN \
      MONITORING_READ_TOKEN MONITORING_TPU_SYNC_TOKEN MONITORING_TPU_ENVIRONMENT \
      MONITORING_METRICS_ENABLED MONITORING_OBSERVABILITY_FILE COMPOSE_PROFILES
files=(-p "tpu-observe-$profile" --env-file "$state/dev.env" -f compose.yaml
       -f compose.heartbeat.yaml -f compose.mock.yaml -f compose.observability.yaml --profile demo)
compose() { docker compose "${files[@]}" "$@"; }
demo() { compose exec -T demo-scheduler python -m scripts.demo_stand "$@"; }
prepare() {
    python3 -m scripts.observability_config prepare "$profile"
    compose config --quiet
}
import_file() {
    compose run --pull never --rm --no-deps -T api python -m scripts.import_resources \
        --database /data/monitoring.db --config "$1"
}
config=config/demo.yaml
if [[ $profile != pilot ]]; then config=tests/fixtures/monitoring/load_20.yaml; fi
case "$action" in
    prepare) prepare ;;
    up)
        offline=0
        for flag in "$@"; do
            case "$flag" in
                --offline) offline=1 ;;
                --fast) [[ $profile == pilot ]] || exit 2; config=tests/fixtures/monitoring/demo_fast.yaml ;;
                *) echo "Неизвестный параметр $flag" >&2; exit 2 ;;
            esac
        done
        prepare
        pull=missing
        if [[ $offline == 1 ]]; then
            pull=never
        else
            compose build api
        fi
        compose up --no-build --pull never --exit-code-from migrate migrate
        import_file "$config"
        services=(api mock-api sender heartbeat demo-scheduler)
        if [[ $profile != load-off ]]; then
            services+=(prometheus grafana)
        fi
        if [[ $profile == pilot ]]; then services+=(node-exporter); fi
        compose up -d --no-build --pull "$pull" "${services[@]}"
        if [[ $profile != load-off ]]; then
            python3 -m scripts.observability_config viewer "$profile"
            echo "Grafana http://127.0.0.1:3000 — viewer, пароль в $state/secrets/viewer"
        fi
        echo "API http://127.0.0.1:18080/docs"
        ;;
    down) compose down ;;
    ps) compose ps -a ;;
    logs) compose logs --tail 80 api demo-scheduler sender mock-api ;;
    status|pause|resume|set) demo "$action" "$@" ;;
    import)
        case "${1:-normal}" in
            normal) import_file "$config" ;;
            fast) [[ $profile == pilot ]] || exit 2; import_file tests/fixtures/monitoring/demo_fast.yaml ;;
            *) exit 2 ;;
        esac ;;
    stop|start)
        case "${1:-}" in
            prometheus|grafana|node-exporter) compose "$action" "$1" ;;
            *) exit 2 ;;
        esac ;;
    check)
        compose run --rm --no-deps --pull never -T --entrypoint /bin/promtool prometheus \
            check config /etc/prometheus/prometheus.yml
        ;;
    *) echo "Команды: prepare, up [--fast] [--offline], ps, logs, check, status, set, pause, resume, import, stop, start, down" ;;
esac
