import argparse
import logging
import os
import random
import string
import time
from typing import Callable, Dict, Optional

import math
import threading

import redis

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Генератор нагрузки для Redis.")
    parser.add_argument("--duration", type=int, default=0, help="Длительность работы в секундах (0 — бесконечно)")
    parser.add_argument("--sleep", type=float, default=None, help="Фиксированная пауза между запросами (устаревший параметр)")
    parser.add_argument("--min-sleep", type=float, default=0.01, help="Минимальная пауза между запросами (сек)")
    parser.add_argument("--max-sleep", type=float, default=0.2, help="Максимальная пауза между запросами (сек)")
    parser.add_argument("--min-clients", type=int, default=1, help="Минимальное число параллельных клиентов")
    parser.add_argument("--max-clients", type=int, default=5, help="Максимальное число параллельных клиентов")
    parser.add_argument("--adjust-interval", type=float, default=30.0, help="Период пересчёта целевого числа клиентов (сек)")
    parser.add_argument("--cycle", type=float, default=120.0, help="Длина цикла синусоиды для нагрузки (сек, 0 — случайные значения)")
    parser.add_argument("--prefix", type=str, default="load", help="Префикс для ключей нагрузки")
    parser.add_argument("--seed-count", type=int, default=50, help="Количество стартовых ключей для мониторинга (0 — не создавать)")
    parser.add_argument("--host", type=str, default=os.environ.get("REDIS_HOST", "localhost"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("REDIS_PORT", "6379")))
    parser.add_argument("--username", type=str, default=os.environ.get("REDIS_USERNAME"))
    parser.add_argument("--password", type=str, default=os.environ.get("REDIS_PASSWORD"))
    args = parser.parse_args()

    if args.min_clients < 1:
        parser.error("--min-clients должно быть >= 1")
    if args.max_clients < args.min_clients:
        parser.error("--max-clients должно быть >= --min-clients")
    if args.min_sleep <= 0 or args.max_sleep <= 0:
        parser.error("Интервалы сна должны быть положительными")
    if args.max_sleep < args.min_sleep:
        parser.error("--max-sleep должно быть >= --min-sleep")
    if args.adjust_interval <= 0:
        parser.error("--adjust-interval должно быть > 0")

    if args.sleep is not None:
        logging.warning("--sleep устарел: используйте --min-sleep/--max-sleep. Применяем фиксированное значение.")
        args.min_sleep = args.sleep
        args.max_sleep = args.sleep

    return args


def random_value(length: int = 32) -> str:
    alphabet = string.ascii_letters + string.digits
    return "".join(random.choice(alphabet) for _ in range(length))


def make_connection(args: argparse.Namespace) -> redis.Redis:
    return redis.Redis(
        host=args.host,
        port=args.port,
        username=args.username,
        password=args.password,
        decode_responses=True,
        socket_timeout=5,
        socket_connect_timeout=5,
    )


def op_set(client: redis.Redis, prefix: str) -> None:
    key = f"{prefix}:kv:{random.randint(0, 1000)}"
    client.set(key, random_value())


def op_get(client: redis.Redis, prefix: str) -> None:
    key = f"{prefix}:kv:{random.randint(0, 1000)}"
    client.get(key)


def op_incr(client: redis.Redis, prefix: str) -> None:
    key = f"{prefix}:counter:{random.randint(0, 100)}"
    client.incr(key)


def op_lpush(client: redis.Redis, prefix: str) -> None:
    key = f"{prefix}:list:{random.randint(0, 50)}"
    client.lpush(key, random_value(8))
    client.ltrim(key, 0, 99)


def op_sadd(client: redis.Redis, prefix: str) -> None:
    key = f"{prefix}:set:{random.randint(0, 50)}"
    client.sadd(key, random_value(8))


def op_hset(client: redis.Redis, prefix: str) -> None:
    key = f"{prefix}:hash:{random.randint(0, 50)}"
    field = random.choice(["a", "b", "c", "d"])
    client.hset(key, field, random_value(12))


OPERATIONS: tuple[Callable[[redis.Redis, str], None], ...] = (
    op_set,
    op_get,
    op_incr,
    op_lpush,
    op_sadd,
    op_hset,
)


class LoadWorker:
    def __init__(self, worker_id: int, args: argparse.Namespace, stats: Dict[str, int], stats_lock: threading.Lock):
        self.worker_id = worker_id
        self.args = args
        self.stats = stats
        self.stats_lock = stats_lock
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self.run, name=f"load-worker-{worker_id}", daemon=True)

    def start(self) -> None:
        logging.info("Стартуем клиента #%s", self.worker_id)
        self.thread.start()

    def stop(self) -> None:
        logging.info("Останавливаем клиента #%s", self.worker_id)
        self.stop_event.set()
        self.thread.join()

    def run(self) -> None:
        client: Optional[redis.Redis] = None
        while not self.stop_event.is_set():
            if client is None:
                try:
                    client = make_connection(self.args)
                    client.ping()
                    logging.debug("Клиент #%s подключился к Redis", self.worker_id)
                except Exception as exc:  # noqa: BLE001
                    logging.warning("Клиент #%s: не удалось подключиться (%s), повтор через 1с", self.worker_id, exc)
                    client = None
                    time.sleep(1.0)
                    continue

            operation = random.choice(OPERATIONS)
            try:
                operation(client, self.args.prefix)
                with self.stats_lock:
                    self.stats["attempts"] += 1
            except Exception as exc:  # noqa: BLE001
                with self.stats_lock:
                    self.stats["errors"] += 1
                logging.debug("Клиент #%s: ошибка операции %s: %s", self.worker_id, operation.__name__, exc)
                client = None
                time.sleep(0.5)
                continue

            sleep_interval = random.uniform(self.args.min_sleep, self.args.max_sleep)
            time.sleep(sleep_interval)


class LoadManager:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.workers: list[LoadWorker] = []
        self.stats: Dict[str, int] = {"attempts": 0, "errors": 0}
        self.stats_lock = threading.Lock()
        self.worker_counter = 0
        self._seed_initial_data()

    def _seed_initial_data(self) -> None:
        if self.args.seed_count <= 0:
            return

        client = None
        try:
            client = make_connection(self.args)
            client.ping()
        except Exception as exc:  # noqa: BLE001
            logging.warning("Не удалось создать стартовые ключи: %s", exc)
            return

        prefix = f"{self.args.prefix}:seed"
        count = self.args.seed_count
        logging.info("Создаём %s стартовых ключей с префиксом %s", count, prefix)

        try:
            pipeline = client.pipeline()
            for i in range(count):
                pipeline.set(f"{prefix}:kv:{i}", random_value(24))
                pipeline.hset(f"{prefix}:hash:{i % 10}", f"field{i}", random_value(12))
                pipeline.sadd(f"{prefix}:set:{i % 10}", random_value(8))
                pipeline.lpush(f"{prefix}:list:{i % 5}", random_value(6))
                pipeline.incr(f"{prefix}:counter:{i % 3}")
                if (i + 1) % 100 == 0:
                    pipeline.execute()
            pipeline.execute()
        except Exception as exc:  # noqa: BLE001
            logging.warning("Ошибка при создании стартовых ключей: %s", exc)
        finally:
            try:
                if client is not None:
                    client.close()
            except Exception:  # noqa: BLE001
                pass

    def scale_to(self, target: int) -> None:
        current = len(self.workers)
        if target > current:
            for _ in range(target - current):
                self.worker_counter += 1
                worker = LoadWorker(self.worker_counter, self.args, self.stats, self.stats_lock)
                self.workers.append(worker)
                worker.start()
        elif target < current:
            for _ in range(current - target):
                worker = self.workers.pop()
                worker.stop()

    def stop_all(self) -> None:
        while self.workers:
            worker = self.workers.pop()
            worker.stop()

    def snapshot(self) -> Dict[str, int]:
        with self.stats_lock:
            return dict(self.stats)


def calculate_target_clients(args: argparse.Namespace, elapsed: float) -> int:
    if args.max_clients == args.min_clients:
        return args.min_clients

    if args.cycle > 0:
        phase = (elapsed % args.cycle) / args.cycle * 2 * math.pi
        ratio = (math.sin(phase) + 1) / 2  # 0..1
    else:
        ratio = random.random()

    span = args.max_clients - args.min_clients
    target = args.min_clients + int(round(ratio * span))
    return max(args.min_clients, min(args.max_clients, target))


def main() -> None:
    args = parse_args()
    manager = LoadManager(args)

    logging.info(
        "Запуск генератора нагрузки: host=%s port=%s prefix=%s duration=%s, клиенты %s-%s",
        args.host,
        args.port,
        args.prefix,
        "∞" if args.duration <= 0 else args.duration,
        args.min_clients,
        args.max_clients,
    )

    end_time = time.time() + args.duration if args.duration > 0 else None
    next_adjust = time.time()
    start_time = time.time()

    try:
        while end_time is None or time.time() < end_time:
            now = time.time()
            if now >= next_adjust:
                elapsed = now - start_time
                target_clients = calculate_target_clients(args, elapsed)
                manager.scale_to(target_clients)
                snapshot = manager.snapshot()
                logging.info(
                    "Целевое число клиентов: %s (активно %s). Всего операций: %s, ошибок: %s",
                    target_clients,
                    len(manager.workers),
                    snapshot["attempts"],
                    snapshot["errors"],
                )
                next_adjust = now + args.adjust_interval

            time.sleep(0.5)
    except KeyboardInterrupt:
        logging.info("Остановлено пользователем.")
    finally:
        manager.stop_all()
        snapshot = manager.snapshot()
        logging.info(
            "Всего операций: %s, ошибок: %s. Активных клиентов было: %s",
            snapshot["attempts"],
            snapshot["errors"],
            manager.worker_counter,
        )


if __name__ == "__main__":
    main()

