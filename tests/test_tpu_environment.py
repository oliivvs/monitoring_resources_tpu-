import pytest

from integrations.tpu.environment import TpuEnvironmentMismatch, validate_environment


@pytest.mark.parametrize("environment", ["dev", "prod"])
def test_same_environment_allowed(environment):
    assert validate_environment(environment, environment) is None


@pytest.mark.parametrize("message, application", [("dev", "prod"), ("prod", "dev")])
def test_cross_environment_rejected(message, application):
    with pytest.raises(TpuEnvironmentMismatch):
        validate_environment(message, application)


def test_unknown_application_environment_rejected():
    with pytest.raises(ValueError):
        validate_environment("test", "test")
