"""Configuration system tests."""


import pytest

from taskflow.config.settings import SchedulerConfig, WorkerConfig, load_config_file
from taskflow.exceptions import ConfigurationError


def test_defaults_validate():
    config = SchedulerConfig()
    config.validate()  # must not raise


def test_invalid_values_rejected_eagerly():
    with pytest.raises(ConfigurationError):
        SchedulerConfig(tick_interval=0).validate()
    with pytest.raises(ConfigurationError):
        SchedulerConfig(dispatch_batch_size=0).validate()
    with pytest.raises(ConfigurationError):
        SchedulerConfig(default_queue="has spaces!").validate()
    with pytest.raises(ConfigurationError):
        SchedulerConfig(timezone="Not/AZone").validate()
    with pytest.raises(ConfigurationError):
        SchedulerConfig(default_misfire_policy="explode").validate()
    with pytest.raises(ConfigurationError):
        SchedulerConfig(default_retries=-1).validate()


def test_unknown_fields_rejected():
    with pytest.raises(ConfigurationError, match="unknown"):
        SchedulerConfig.from_dict({"nonsense_field": 1})


def test_from_dict_and_merge():
    base = SchedulerConfig(default_queue="a", tick_interval=1.0)
    merged = base.merged(default_queue="b")
    assert merged.default_queue == "b"
    assert merged.tick_interval == 1.0


def test_env_overrides(tmp_path, monkeypatch):
    monkeypatch.setenv("TASKFLOW_DEFAULT_QUEUE", "from-env")
    monkeypatch.setenv("TASKFLOW_WORKER_CONCURRENCY", "7")
    monkeypatch.setenv("TASKFLOW_DISPATCH_BATCH_SIZE", "25")
    monkeypatch.setenv("TASKFLOW_ENGINE_ENABLED", "false")
    config = SchedulerConfig.from_env()
    assert config.default_queue == "from-env"
    assert config.worker_concurrency == 7
    assert config.dispatch_batch_size == 25
    assert config.engine_enabled is False


def test_toml_loading(tmp_path):
    toml_file = tmp_path / "taskflow.toml"
    toml_file.write_text(
        """
[taskflow]
default_queue = "toml-queue"
tick_interval = 2.5

[taskflow.worker]
concurrency = 3
queues = ["a", "b"]
"""
    )
    data = load_config_file(toml_file)
    config = SchedulerConfig.from_dict(data)
    assert config.default_queue == "toml-queue"
    assert config.tick_interval == 2.5

    worker = WorkerConfig.from_dict(data.get("worker", {}))
    assert worker.concurrency == 3
    assert worker.queues == ("a", "b")


def test_invalid_toml_raises_configuration_error(tmp_path):
    bad = tmp_path / "bad.toml"
    bad.write_text("not [valid toml")
    with pytest.raises(ConfigurationError):
        load_config_file(bad)
    with pytest.raises(ConfigurationError):
        load_config_file(tmp_path / "missing.toml")


def test_worker_config_validation():
    with pytest.raises(ConfigurationError):
        WorkerConfig(queues=()).validate()
    with pytest.raises(ConfigurationError):
        WorkerConfig(concurrency=0).validate()
    assert WorkerConfig.from_dict({"queues": "a,b"}) == WorkerConfig(queues=("a", "b"))


def test_adaptive_concurrency_config_validation():
    config = SchedulerConfig(
        worker_adaptive_concurrency=True,
        worker_min_concurrency=2,
        worker_max_concurrency=8,
        worker_target_latency=0.5,
    )
    config.validate()
    adaptive = config.worker_adaptive_config()
    assert adaptive.enabled is True
    assert (adaptive.min_concurrency, adaptive.max_concurrency) == (2, 8)

    with pytest.raises(ConfigurationError):
        SchedulerConfig(worker_min_concurrency=0).validate()
    with pytest.raises(ConfigurationError):
        SchedulerConfig(worker_min_concurrency=5, worker_max_concurrency=4).validate()
    with pytest.raises(ConfigurationError):
        SchedulerConfig(worker_target_latency=0).validate()

    worker = WorkerConfig(
        queues=("default",),
        adaptive_concurrency=True,
        min_concurrency=2,
        max_concurrency=8,
    )
    worker.validate()
    assert worker.adaptive_config().enabled is True
    with pytest.raises(ConfigurationError):
        WorkerConfig(max_concurrency=0).validate()


def test_adaptive_concurrency_env_overrides(monkeypatch):
    monkeypatch.setenv("TASKFLOW_WORKER_ADAPTIVE_CONCURRENCY", "true")
    monkeypatch.setenv("TASKFLOW_WORKER_MIN_CONCURRENCY", "2")
    monkeypatch.setenv("TASKFLOW_WORKER_MAX_CONCURRENCY", "9")
    monkeypatch.setenv("TASKFLOW_WORKER_TARGET_LATENCY", "0.75")
    config = SchedulerConfig.from_env()
    assert config.worker_adaptive_concurrency is True
    assert config.worker_min_concurrency == 2
    assert config.worker_max_concurrency == 9
    assert config.worker_target_latency == pytest.approx(0.75)


def test_queue_name_with_a_trailing_newline_is_rejected():
    with pytest.raises(ConfigurationError, match="not a valid queue name"):
        SchedulerConfig(default_queue="jobs\n").validate()
    SchedulerConfig(default_queue="jobs").validate()
