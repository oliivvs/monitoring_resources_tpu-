#!/usr/bin/env bash
# Собираем только зафиксированную версию. Рабочая директория и .env не нужны.
set -euo pipefail
cd "$(dirname "$0")/.."
commit=$(git rev-parse --verify 'HEAD^{commit}')
rev=$(git rev-parse --short "$commit")
app="tpu-monitoring:observe-v3-$rev"
images=(prom/prometheus:v3.5.1 grafana/grafana:12.2.1 prom/node-exporter:v1.9.1)
dest="release-observe/$rev"
if [[ -e "$dest" ]]; then
  echo "Комплект уже существует: $dest" >&2
  exit 1
fi

mkdir -p release-observe
stage=$(mktemp -d release-observe/.pack.XXXXXXXX)
trap 'rm -rf -- "$stage"' EXIT
source_dir="tpu-monitoring-$rev"
src="$stage/$source_dir"
out="$stage/release"
mkdir "$src" "$out"
git archive --format=tar "$commit" | tar -xf - -C "$src"

# Если секреты или данные по ошибке уже есть в Git, не передаём их даже
# сборщику Docker. Вместо текущих адресов включаем только описание формата.
blocked=$(find "$src" \( -type l -o -name .git -o -name .observe -o -name secrets \
  -o -name .env -o \( -name '.env.*' ! -name .env.example \) \
  -o -name '*.sqlite*' -o -name '*.db' -o -name '*.db-*' -o -name '*.log*' \
  -o -name '*.key' -o -name '*.pem' -o -name '*.p12' -o -name '*.tar*' \
  -o \( -path '*/ops/prometheus/targets/*' ! -name README.md \) \) -print)
if [[ -n "$blocked" ]]; then
  echo "В коммите обнаружены закрытые данные, архивы или символьные ссылки." >&2
  exit 1
fi
for path in .env.example Dockerfile compose.observability.yaml scripts/demo_observability.sh \
    config/demo.yaml ops/prometheus/rules.yml ops/prometheus/rules.test.yml; do
  [[ -f "$src/$path" ]] || { echo "В $rev отсутствует $path" >&2; exit 1; }
done

printf '%s\n' "$rev" > "$src/OBSERVE_REVISION"
docker build --tag "$app" --label "org.opencontainers.image.revision=$commit" "$src"
platform=$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$app")
for image in "${images[@]}"; do
  if [[ "$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$image" 2>/dev/null || true)" != "$platform" ]]; then
    docker pull --platform "$platform" "$image"
  fi
done
docker image save --output "$out/images-$rev.tar" "$app" "${images[@]}"

cat > "$src/START_HERE.txt" <<EOF
Мониторинг ТПУ. Демонстрационная сборка $commit
Платформа образов Docker — $platform. Потребуются Docker Compose v2 или новее,
Bash, Python 3.12 и свободные локальные порты 3000, 18080 и 18081.
В каталоге с обоими архивами выполните

docker load --input images-$rev.tar
tar -xzf source-$rev.tar.gz
cd $source_dir
bash scripts/demo_observability.sh up --offline

При первом запуске скрипт создаст локальные секреты DEV.
Панели Grafana доступны по http://127.0.0.1:3000
Вход под учётной записью viewer. Пароль в .observe/pilot/secrets/viewer.
Документация API доступна по http://127.0.0.1:18080/docs
На стенде используются portal-http и portal-tcp, получатель событий — Mock API.
Для просмотра состояния и проверки правил запустите

bash scripts/demo_observability.sh ps
bash scripts/demo_observability.sh status
bash scripts/demo_observability.sh verify
bash scripts/demo_observability.sh check
docker run --rm --network none -v "\$PWD/ops/prometheus:/etc/prometheus:ro" --entrypoint /bin/promtool prom/prometheus:v3.5.1 test rules /etc/prometheus/rules.test.yml

Команды управления режимами и порядок проверок П1–П8 приведены в SPEC.md.
Для остановки с сохранением томов выполните

bash scripts/demo_observability.sh down

В комплект вошли образы
$app
$(printf '%s\n' "${images[@]}")
EOF
cp "$src/OBSERVE_REVISION" "$src/START_HERE.txt" "$out/"
COPYFILE_DISABLE=1 tar -czf "$out/source-$rev.tar.gz" -C "$stage" "$source_dir"
mv "$out" "$dest"
printf 'Готово: %s (%s)\n' "$dest" "$platform"
