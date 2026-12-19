"""Проверка комплекта без настоящей сборки и без изменений Git."""

import os
from pathlib import Path
import shutil
import subprocess
import tarfile

import pytest


@pytest.mark.skipif(os.name == "nt" or not shutil.which("bash"), reason="Нужны Bash и tar")
def test_package_uses_only_archived_revision(tmp_path):
    work = tmp_path / "рабочая копия"
    tools = work / "scripts"
    tools.mkdir(parents=True)
    package = "scripts/package_observability.sh"
    shutil.copyfile(Path(__file__).resolve().parents[1] / package, work / package)
    (work / ".env").write_text("local-only")
    archived = tmp_path / "revision"
    for name in (
        ".env.example", "Dockerfile", "compose.observability.yaml", "scripts/demo_observability.sh",
        "config/demo.yaml", "ops/prometheus/rules.yml", "ops/prometheus/rules.test.yml",
    ):
        (archived / name).parent.mkdir(parents=True, exist_ok=True)
        (archived / name).touch()

    # Подменяем только интерфейсы Git и Docker, архивы создаёт настоящий tar.
    git = tools / "git"
    git.write_text("""#!/bin/sh
case "$1 $2" in
  "rev-parse --verify") echo 1234567890123456789012345678901234567890 ;;
  "rev-parse --short") echo 1234567 ;;
  "archive --format=tar") tar -cf - -C "$ARCHIVED" . ;;
  *) exit 1 ;;
esac
""")
    docker = tools / "docker"
    docker.write_text("""#!/bin/sh
echo "$@" >> docker.calls
case "$1 $2" in
  "build --tag") test "$3" = tpu-monitoring:observe-v3-1234567 &&
                 test -f "$6/OBSERVE_REVISION" && test ! -e "$6/.env" ;;
  "image inspect") echo linux/arm64 ;;
  "image save") test "$3" = --output && printf '%s' "$*" > "$4" ;;
  *) exit 1 ;;
esac
""")
    git.chmod(0o755)
    docker.chmod(0o755)
    env = {**os.environ, "PATH": f"{tools}:{os.environ['PATH']}", "ARCHIVED": str(archived)}
    command = ["bash", package]
    (archived / "private.sqlite").touch()
    assert subprocess.run(command, cwd=work, env=env).returncode != 0
    assert not (work / "docker.calls").exists()
    (archived / "private.sqlite").unlink()
    subprocess.run(command, cwd=work, env=env, check=True)
    folder = work / "release-observe/1234567"
    assert (folder / "OBSERVE_REVISION").read_text().strip() == "1234567"
    saved = (folder / "images-1234567.tar").read_text().split()
    assert saved[4:] == [
        "tpu-monitoring:observe-v3-1234567", "prom/prometheus:v3.5.1",
        "grafana/grafana:12.2.1", "prom/node-exporter:v1.9.1",
    ]
    with tarfile.open(folder / "source-1234567.tar.gz") as archive:
        prefix = "tpu-monitoring-1234567/"
        assert prefix + ".env" not in archive.getnames()
        assert prefix + ".env.example" in archive.getnames()
        assert archive.extractfile(prefix + "OBSERVE_REVISION").read() == b"1234567\n"
        assert b"up --offline" in archive.extractfile(prefix + "START_HERE.txt").read()
