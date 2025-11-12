import logging
import os
import time

from prometheus_client import REGISTRY, start_http_server

from redis_exporter.collector import RedisCollector

# Настраиваем базовое логирование для чтения Prometheus
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

REDIS_HOST = os.environ.get("REDIS_HOST", "localhost")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))
REDIS_USERNAME = os.environ.get("REDIS_USERNAME")
REDIS_PASSWORD = os.environ.get("REDIS_PASSWORD")
EXPORTER_PORT = int(os.environ.get("EXPORTER_PORT", "8001"))


def main() -> None:
    logging.info("Запуск Redis-экспортера на порту %s", EXPORTER_PORT)
    logging.info("Цель Redis: %s:%s", REDIS_HOST, REDIS_PORT)

    start_http_server(EXPORTER_PORT)

    REGISTRY.register(
        RedisCollector(
            REDIS_HOST,
            REDIS_PORT,
            REDIS_PASSWORD,
            username=REDIS_USERNAME,
        ),
    )

    try:
        while True:
            # Prometheus дергает эндпоинт асинхронно; чтобы процесс не завершался, держим его живым.
            time.sleep(1)
    except KeyboardInterrupt:
        logging.info("Экспортер остановлен.")


if __name__ == "__main__":
    main()
