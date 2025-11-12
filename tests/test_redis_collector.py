from typing import Any, Dict, Optional

import pytest

from redis_exporter.collector import DEFAULT_INFO_METRICS, RedisCollector


class DummyRedis:
    def __init__(self, info_data: Dict[str, Any], commandstats: Dict[str, Any]):
        self._info_data = info_data
        self._commandstats = commandstats
        self.ping_called = 0

    def ping(self):
        self.ping_called += 1

    def info(self, section: str):
        if section == "all":
            return self._info_data
        if section == "commandstats":
            return self._commandstats
        raise ValueError(f"Unexpected section {section}")


class DummyCollector(RedisCollector):
    def __init__(self, info_data: Dict[str, Any], commandstats: Dict[str, Any]):
        self._info_data = info_data
        self._commandstats = commandstats
        super().__init__(host="dummy", port=0, password=None)
        self.connection = DummyRedis(info_data, commandstats)

    def _connect(self):
        # Перегружаем чтобы не пытаться подключиться к реальному Redis.
        if not isinstance(getattr(self, "connection", None), DummyRedis):
            self.connection = DummyRedis(self._info_data, self._commandstats)


def collect_metrics(collector: RedisCollector):
    return list(collector.collect())


def find_sample(metrics, name: str, labels: Optional[Dict[str, Any]] = None):
    for metric in metrics:
        for sample in metric.samples:
            if sample.name == name:
                if labels is None or sample.labels == labels:
                    return sample
    return None


def test_default_info_metrics_emitted():
    info = {
        "uptime_in_seconds": 100,
        "connected_clients": 5,
        "used_memory": 1024,
        "total_commands_processed": 2000,
        "keyspace_hits": 1500,
        "keyspace_misses": 500,
        "total_net_input_bytes": 10000,
        "total_net_output_bytes": 8000,
        "expired_keys": 10,
        "evicted_keys": 0,
        "redis_version": "7.0.0",
        "redis_mode": "standalone",
        "role": "master",
    }
    commandstats = {
        "cmdstat_get": {"calls": 500},
        "cmdstat_set": {"calls": 300},
    }

    collector = DummyCollector(info, commandstats)
    metrics = collect_metrics(collector)

    for metric_config in DEFAULT_INFO_METRICS:
        sample = find_sample(metrics, metric_config.name)
        assert sample is not None, f"Sample {metric_config.name} missing"
        assert sample.value == pytest.approx(float(info.get(metric_config.redis_key, 0)))


def test_maxmemory_metric_included_even_zero():
    info = {
        "maxmemory": 0,
        "redis_version": "7.0.0",
        "redis_mode": "standalone",
        "role": "master",
    }
    commandstats = {}
    collector = DummyCollector(info, commandstats)
    metrics = collect_metrics(collector)
    sample = find_sample(metrics, "redis_maxmemory_bytes")
    assert sample is not None
    assert sample.value == 0


def test_db_metrics_joined():
    info = {
        "redis_version": "7.0.0",
        "redis_mode": "standalone",
        "role": "master",
        "db0": "keys=10,expires=5,avg_ttl=0",
        "db1": {"keys": 2, "expires": 0, "avg_ttl": 0},
    }
    commandstats = {}

    collector = DummyCollector(info, commandstats)
    metrics = collect_metrics(collector)
    key_samples = [
        (sample.labels["db"], sample.value)
        for metric in metrics
        if metric.name == "redis_db_keys"
        for sample in metric.samples
    ]
    values = dict(key_samples)
    assert values == {"db0": 10, "db1": 2}


def test_command_calls_metric():
    info = {
        "redis_version": "7.0.0",
        "redis_mode": "standalone",
        "role": "master",
    }
    commandstats = {
        "cmdstat_get": {"calls": 100},
        "cmdstat_blpop": {"calls": 20},
    }

    collector = DummyCollector(info, commandstats)
    metrics = collect_metrics(collector)
    labels = {
        sample.labels["command"]: sample.value
        for metric in metrics
        if metric.name == "redis_command_calls"
        for sample in metric.samples
    }
    assert labels == {"get": 100, "blpop": 20}

