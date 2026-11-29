
"""N33: регрессионные проверки нагрузочного сценария."""

import pytest

from scripts.n33_load_test import (
    percentile,
    run_load,
)


def test_percentile_calculation():

    values = list(range(1, 101))

    assert percentile(values, 0.95) == 95

    assert percentile(values, 0.5) == 50

    assert percentile(values, 1.0) == 100


def test_empty_percentile_rejected():

    with pytest.raises(ValueError):

        percentile([], 0.95)


@pytest.mark.asyncio
async def test_monitoring_load():

    report = await run_load(
        resources=20,
        concurrency=4,
        timeout=60,
    )

    assert report["resources"] == 20

    assert report["checks"] == 20

    assert report["up"] == 16

    assert report["down"] == 4

    assert report["events"] == 40

    assert report["delivered"] == 40

    assert report["lost_events"] == 0

    assert report["duplicate_deliveries"] == 0

    assert 2 <= report["peak_concurrency"] <= 4

    assert report["http_p95_ms"] > 0

    assert report["sqlite_integrity"] == "ok"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "resources, concurrency",
    [
        (0, 5),
        (1001, 5),
        (10, 0),
        (10, 129),
    ],
)
async def test_invalid_load_settings(
    resources,
    concurrency,
):

    with pytest.raises(ValueError):

        await run_load(
            resources=resources,
            concurrency=concurrency,
        )
