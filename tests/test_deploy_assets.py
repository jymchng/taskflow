"""The shipped Compose and Kubernetes assets must share one store.

Every process of a stack has to open the same database: with separate stores
each one starts and reports healthy, but schedule fires never reach a worker.
"""

from __future__ import annotations

import tomllib
from pathlib import Path
from typing import Any

import pytest

from taskflow.backends.sqlite import SQLitePersistence

yaml = pytest.importorskip("yaml")

ROOT = Path(__file__).resolve().parents[1]


def _compose(path: str) -> dict[str, Any]:
    # Compose merge tags such as !override are not used in the shipped files.
    return yaml.safe_load((ROOT / path).read_text(encoding="utf-8"))


def _config(text: str) -> dict[str, Any]:
    return tomllib.loads(text)["taskflow"]


def _config_path(command: list[str]) -> str:
    return command[command.index("--config") + 1]


@pytest.mark.parametrize("path", ["docker-compose.yml", "deploy/docker-compose.yml"])
def test_compose_redis_uses_a_valid_noeviction_policy(path):
    command = _compose(path)["services"]["redis"]["command"]
    assert "--noeviction" not in command  # not an option: Redis exits at startup
    assert command[command.index("--maxmemory-policy") + 1] == "noeviction"


def test_compose_scheduler_and_worker_share_one_database():
    stack = _compose("deploy/docker-compose.yml")
    databases = set()
    for name, engine in (("scheduler", True), ("worker", False)):
        service = stack["services"][name]
        mounts = dict(volume.split(":")[:2][::-1] for volume in service["volumes"])
        config_path = Path(_config_path(service["command"]))
        source = ROOT / "deploy" / mounts[str(config_path.parent)] / config_path.name
        config = _config(source.read_text(encoding="utf-8"))
        assert config["backend"] == "sqlite"
        # Only the scheduler fires schedules.
        assert config.get("engine_enabled", True) is engine
        volume = mounts[str(Path(config["sqlite_path"]).parent)]
        assert volume in stack["volumes"]
        databases.add((volume, config["sqlite_path"]))
    assert len(databases) == 1


def test_kubernetes_runs_one_pod_on_one_persistent_database():
    documents = list(
        yaml.safe_load_all((ROOT / "deploy/k8s/taskflow.yaml").read_text(encoding="utf-8"))
    )
    by_kind: dict[str, list[dict[str, Any]]] = {}
    for document in documents:
        by_kind.setdefault(document["kind"], []).append(document)

    (deployment,) = by_kind["Deployment"]
    (config_map,) = by_kind["ConfigMap"]
    (claim,) = by_kind["PersistentVolumeClaim"]
    # SQLite cannot be shared between nodes, or between an old and a new pod.
    assert deployment["spec"]["replicas"] == 1
    assert deployment["spec"]["strategy"] == {"type": "Recreate"}

    pod = deployment["spec"]["template"]["spec"]
    volumes = {volume["name"]: volume for volume in pod["volumes"]}
    paths = set()
    for container in pod["containers"]:
        config = _config(config_map["data"][Path(_config_path(container["command"])).name])
        assert config["backend"] == "sqlite"
        assert config.get("engine_enabled", True) is (container["name"] == "scheduler")
        paths.add(config["sqlite_path"])
        mounts = {mount["mountPath"]: mount["name"] for mount in container["volumeMounts"]}
        data = volumes[mounts[str(Path(config["sqlite_path"]).parent)]]
        assert data["persistentVolumeClaim"]["claimName"] == claim["metadata"]["name"]
    assert len(paths) == 1


async def test_demo_schedule_is_created_only_once(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))  # examples/ is not installed
    from examples.distributed.schedules import ensure_schedules

    path = tmp_path / "demo.sqlite3"
    assert await ensure_schedules(path) is True
    assert await ensure_schedules(path) is False

    persistence = SQLitePersistence(path)
    await persistence.connect()
    try:
        page = await persistence.list_schedules()
    finally:
        await persistence.close()
    assert [record.task_name for record in page.items] == ["reports.generate"]
    assert page.items[0].queue == "reports"
