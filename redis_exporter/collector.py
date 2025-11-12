import logging
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any, Literal, Optional, cast

import redis
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, InfoMetricFamily
from prometheus_client.metrics_core import Metric
from prometheus_client.registry import Collector
from redis.exceptions import RedisError


@dataclass(frozen=True)
class InfoMetricConfig:
    """Настройка метрики, извлекаемой по ключу из INFO."""

    name: str
    description: str
    redis_key: str
    metric_type: Literal["gauge", "counter"]


# Метрики INFO, собираемые по умолчанию.
DEFAULT_INFO_METRICS: tuple[InfoMetricConfig, ...] = (
    InfoMetricConfig("redis_uptime_in_seconds", "Redis server uptime in seconds", "uptime_in_seconds", "gauge"),
    InfoMetricConfig("redis_connected_clients", "Number of connected clients", "connected_clients", "gauge"),
    InfoMetricConfig("redis_used_memory_bytes", "Used memory in bytes", "used_memory", "gauge"),
    InfoMetricConfig(
        "redis_commands_processed_total",
        "Total number of commands processed",
        "total_commands_processed",
        "counter",
    ),
    InfoMetricConfig("redis_keyspace_hits_total", "Total number of keyspace hits", "keyspace_hits", "counter"),
    InfoMetricConfig("redis_keyspace_misses_total", "Total number of keyspace misses", "keyspace_misses", "counter"),
    InfoMetricConfig("redis_net_input_bytes_total", "Total bytes read from network", "total_net_input_bytes", "counter"),
    InfoMetricConfig(
        "redis_net_output_bytes_total",
        "Total bytes written to network",
        "total_net_output_bytes",
        "counter",
    ),
    InfoMetricConfig("redis_expired_keys_total", "Total number of expired keys", "expired_keys", "counter"),
    InfoMetricConfig(
        "redis_evicted_keys_total",
        "Total number of evicted keys (due to maxmemory)",
        "evicted_keys",
        "counter",
    ),
)


class RedisCollector(Collector):
    """Кастомный коллектор для метрик Redis, имитирующий дашборд."""

    def __init__(
        self,
        host: str,
        port: int,
        password: Optional[str],
        *,
        username: Optional[str] = None,
    ) -> None:
        self.redis_host = host
        self.redis_port = port
        self.redis_password = password
        self.redis_username = username
        self.connection: Optional[redis.Redis] = None
        self._connect()

    def _connect(self) -> None:
        """Устанавливает соединение с Redis."""
        try:
            self.connection = redis.Redis(
                host=self.redis_host,
                port=self.redis_port,
                username=self.redis_username,
                password=self.redis_password,
                decode_responses=True,
                socket_timeout=5,
                socket_connect_timeout=5,
            )
            # Быстрый ping для проверки, что соединение рабочее прямо сейчас.
            self.connection.ping()
            if self.redis_username:
                logging.info(
                    "Успешное подключение к Redis: %s:%s (user=%s)",
                    self.redis_host,
                    self.redis_port,
                    self.redis_username,
                )
            else:
                logging.info("Успешное подключение к Redis: %s:%s", self.redis_host, self.redis_port)
        except Exception as exc:
            logging.error("Не удалось подключиться к Redis: %s", exc)
            self.connection = None

    def _collect_info_metrics(self, info: Mapping[str, Any]) -> Iterable[Metric]:
        """Возвращает метрики, напрямую извлекаемые из INFO."""
        for metric_config in DEFAULT_INFO_METRICS:
            raw_value = info.get(metric_config.redis_key)
            if raw_value is None:
                logging.debug(
                    "Ключ %s отсутствует в ответе INFO, метрика %s пропущена",
                    metric_config.redis_key,
                    metric_config.name,
                )
                continue

            try:
                value = float(raw_value)
            except (TypeError, ValueError):
                logging.warning(
                    "Невозможно преобразовать значение INFO[%s]=%r для метрики %s",
                    metric_config.redis_key,
                    raw_value,
                    metric_config.name,
                )
                continue

            # Создаём нужный тип метрики на лету в зависимости от конфигурации.
            metric_family = GaugeMetricFamily if metric_config.metric_type == "gauge" else CounterMetricFamily
            metric = metric_family(metric_config.name, metric_config.description)
            metric.add_metric([], value)
            yield metric

    def _collect_maxmemory_metric(self, info: Mapping[str, Any]) -> Iterable[Metric]:
        """Возвращает метрику максимального объёма памяти, если значение задано."""
        raw_maxmemory = info.get("maxmemory")
        if raw_maxmemory is None:
            return

        try:
            maxmemory = int(raw_maxmemory)
        except (TypeError, ValueError):
            logging.debug("maxmemory имеет непредвиденное значение: %r", raw_maxmemory)
            return

        metric = GaugeMetricFamily("redis_maxmemory_bytes", "Max memory configuration in bytes")
        metric.add_metric([], maxmemory)
        yield metric

    def _collect_db_metrics(self, info: Mapping[str, Any]) -> Iterable[Metric]:
        """Собирает статистику ключей по базам."""
        db_keys_gauge = GaugeMetricFamily("redis_db_keys", "Total keys in a DB", labels=["db"])
        db_expiring_gauge = GaugeMetricFamily("redis_db_expiring_keys", "Expiring keys in a DB", labels=["db"])
        has_data = False

        for db_name, db_info in info.items():
            if not db_name.startswith("db"):
                continue

            try:
                if isinstance(db_info, str):
                    db_stats = dict(item.split("=", 1) for item in db_info.split(",") if "=" in item)
                    keys = int(db_stats.get("keys", "0"))
                    expires = int(db_stats.get("expires", "0"))
                elif isinstance(db_info, Mapping):
                    keys = int(db_info.get("keys", 0))
                    expires = int(db_info.get("expires", 0))
                else:
                    logging.warning("Неожиданный формат статистики БД %s: %r", db_name, db_info)
                    continue
            except (ValueError, TypeError):
                logging.warning("Не удалось распарсить статистику БД %s: %r", db_name, db_info)
                continue

            db_keys_gauge.add_metric([db_name], keys)
            db_expiring_gauge.add_metric([db_name], expires)
            has_data = True

        if has_data:
            yield db_keys_gauge
            yield db_expiring_gauge

    def _collect_command_metrics(self, commandstats: Mapping[str, Any]) -> Iterable[Metric]:
        """Возвращает счётчик вызовов команд."""
        cmd_calls_total = CounterMetricFamily(
            "redis_command_calls_total",
            "Total calls per command",
            labels=["command"],
        )
        has_data = False

        for cmd_stat_name, stats in commandstats.items():
            if not cmd_stat_name.startswith("cmdstat_"):
                continue

            command = cmd_stat_name.replace("cmdstat_", "")
            if isinstance(stats, Mapping):
                raw_calls = stats.get("calls")
            else:
                logging.debug("Неожиданный формат статистики команды %s: %r", command, stats)
                continue

            if raw_calls is None:
                logging.debug("В статистике команды %s отсутствует поле 'calls'", command)
                continue

            try:
                calls = int(raw_calls)
            except (TypeError, ValueError):
                logging.warning("Невозможно преобразовать количество вызовов команды %s: %r", command, raw_calls)
                continue

            cmd_calls_total.add_metric([command], calls)
            has_data = True

        if has_data:
            yield cmd_calls_total

    def _collect_info_metadata(self, info: Mapping[str, Any]) -> Iterable[Metric]:
        """Формирует информационную метрику о версии Redis."""
        info_metric = InfoMetricFamily("redis", "Redis server information")
        info_metric.add_metric(
            [],
            {
                "version": str(info.get("redis_version", "unknown")),
                "mode": str(info.get("redis_mode", "standalone")),
                "role": str(info.get("role", "unknown")),
            },
        )
        yield info_metric

    def collect(self) -> Iterable[Metric]:
        """Вызывается Prometheus при скрапинге /metrics и возвращает метрики."""
        if not self.connection:
            self._connect()

        if not self.connection:
            logging.warning("Пропуск сбора метрик: нет подключения к Redis.")
            return

        try:
            info = cast(dict[str, Any], self.connection.info("all"))
            commandstats = cast(dict[str, Any], self.connection.info("commandstats"))

            # Сначала собираем индивидуальные метрики из INFO.
            yield from self._collect_info_metrics(info)
            # Затем дополнительную конфигурацию по используемой памяти.
            yield from self._collect_maxmemory_metric(info)
            # Информация по ключам в каждой БД.
            yield from self._collect_db_metrics(info)
            # Сводка по вызовам команд.
            yield from self._collect_command_metrics(commandstats)
            # И финальная информационная метрика о версии Redis.
            yield from self._collect_info_metadata(info)

        except RedisError as exc:
            logging.error("Ошибка Redis во время сбора метрик: %s", exc)
            self._connect()
        except Exception as exc:  # noqa: BLE001 - логируем любые исключения
            logging.error("Неожиданная ошибка при сборе метрик: %s", exc)


