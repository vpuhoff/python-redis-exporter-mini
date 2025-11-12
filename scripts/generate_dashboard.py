from __future__ import annotations

# pyright: reportGeneralTypeIssues=false

import argparse
import json
from pathlib import Path
from typing import Any, cast

from grafanalib.core import (
    BYTES_FORMAT,
    Dashboard,
    DataSourceInput,
    Graph,
    GridPos,
    OPS_FORMAT,
    Target,
    YAxes,
    YAxis,
)

DashboardCls = cast(Any, Dashboard)
DataSourceInputCls = cast(Any, DataSourceInput)
GraphCls = cast(Any, Graph)
GridPosCls = cast(Any, GridPos)
TargetCls = cast(Any, Target)
YAxesCls = cast(Any, YAxes)
YAxisCls = cast(Any, YAxis)


def _to_json_serializable(obj: Any) -> Any:
    """Рекурсивно преобразует объекты grafanalib в структуры, пригодные для json.dumps."""
    if hasattr(obj, "to_json_data"):
        return _to_json_serializable(obj.to_json_data())
    if isinstance(obj, dict):
        return {key: _to_json_serializable(value) for key, value in obj.items()}
    if isinstance(obj, list):
        return [_to_json_serializable(item) for item in obj]
    if isinstance(obj, tuple):
        return [_to_json_serializable(item) for item in obj]
    return obj


def build_dashboard(title: str, datasource_variable: str) -> Dashboard:
    """Создаёт объект Dashboard для Grafana."""
    datasource_ref = f"${{{datasource_variable}}}"

    panels = [
        GraphCls(
            title="Redis Memory Usage",
            dataSource=datasource_ref,
            targets=[TargetCls(expr="redis_used_memory_bytes", legendFormat="used memory")],
            gridPos=GridPosCls(h=8, w=12, x=0, y=0),
            yAxes=YAxesCls(
                left=YAxisCls(format=BYTES_FORMAT),
                right=YAxisCls(format=BYTES_FORMAT),
            ),
        ),
        GraphCls(
            title="Connected Clients",
            dataSource=datasource_ref,
            targets=[TargetCls(expr="redis_connected_clients", legendFormat="clients")],
            gridPos=GridPosCls(h=8, w=12, x=12, y=0),
        ),
        GraphCls(
            title="Commands Rate",
            dataSource=datasource_ref,
            targets=[
                TargetCls(
                    expr="rate(redis_commands_processed_total[5m])",
                    legendFormat="commands/s",
                ),
            ],
            gridPos=GridPosCls(h=8, w=12, x=0, y=8),
            yAxes=YAxesCls(
                left=YAxisCls(format=OPS_FORMAT),
                right=YAxisCls(format=OPS_FORMAT),
            ),
        ),
        GraphCls(
            title="Keyspace Hits vs Misses",
            dataSource=datasource_ref,
            targets=[
                TargetCls(
                    expr="rate(redis_keyspace_hits_total[5m])",
                    legendFormat="hits",
                    refId="A",
                ),
                TargetCls(
                    expr="rate(redis_keyspace_misses_total[5m])",
                    legendFormat="misses",
                    refId="B",
                ),
            ],
            gridPos=GridPosCls(h=8, w=12, x=12, y=8),
            yAxes=YAxesCls(
                left=YAxisCls(format=OPS_FORMAT),
                right=YAxisCls(format=OPS_FORMAT),
            ),
        ),
        GraphCls(
            title="Network Throughput",
            dataSource=datasource_ref,
            targets=[
                TargetCls(
                    expr="rate(redis_net_input_bytes_total[5m])",
                    legendFormat="input bytes/s",
                    refId="A",
                ),
                TargetCls(
                    expr="rate(redis_net_output_bytes_total[5m])",
                    legendFormat="output bytes/s",
                    refId="B",
                ),
            ],
            gridPos=GridPosCls(h=8, w=12, x=0, y=16),
            yAxes=YAxesCls(
                left=YAxisCls(format=BYTES_FORMAT),
                right=YAxisCls(format=BYTES_FORMAT),
            ),
        ),
        GraphCls(
            title="Key Expiration Activity",
            dataSource=datasource_ref,
            targets=[
                TargetCls(
                    expr="rate(redis_expired_keys_total[5m])",
                    legendFormat="expired keys/s",
                    refId="A",
                ),
                TargetCls(
                    expr="rate(redis_evicted_keys_total[5m])",
                    legendFormat="evicted keys/s",
                    refId="B",
                ),
            ],
            gridPos=GridPosCls(h=8, w=12, x=12, y=16),
            yAxes=YAxesCls(
                left=YAxisCls(format=OPS_FORMAT),
                right=YAxisCls(format=OPS_FORMAT),
            ),
        ),
        GraphCls(
            title="Keys per Database",
            dataSource=datasource_ref,
            targets=[
                TargetCls(
                    expr='redis_db_keys',
                    legendFormat="{{db}}",
                ),
            ],
            gridPos=GridPosCls(h=8, w=12, x=0, y=24),
        ),
        GraphCls(
            title="Command Call Rate",
            dataSource=datasource_ref,
            targets=[
                TargetCls(
                    expr="rate(redis_command_calls_total[5m])",
                    legendFormat="{{command}}",
                ),
            ],
            gridPos=GridPosCls(h=8, w=12, x=12, y=24),
            yAxes=YAxesCls(
                left=YAxisCls(format=OPS_FORMAT),
                right=YAxisCls(format=OPS_FORMAT),
            ),
        ),
    ]

    dashboard = DashboardCls(
        title=title,
        tags=["redis", "prometheus"],
        timezone="browser",
        inputs=[
            DataSourceInputCls(
                name=datasource_variable,
                label="Prometheus",
                description="Prometheus datasource for Redis metrics",
                pluginId="prometheus",
                pluginName="Prometheus",
            ),
        ],
        panels=panels,
    )

    return dashboard.auto_panel_ids()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Генерирует Grafana dashboard JSON для метрик Redis Exporter Mini.",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=Path("redis-exporter-dashboard.json"),
        help="Путь к файлу, куда будет сохранён dashboard (по умолчанию redis-exporter-dashboard.json).",
    )
    parser.add_argument(
        "--title",
        default="Redis Exporter Mini",
        help="Заголовок дашборда Grafana.",
    )
    parser.add_argument(
        "--datasource-var",
        default="DS_PROMETHEUS",
        help="Имя переменной источника данных Grafana (используется как ${VARIABLE}).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    dashboard = build_dashboard(args.title, args.datasource_var)
    json_data = _to_json_serializable(dashboard.to_json_data())
    args.output.write_text(json.dumps(json_data, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()


