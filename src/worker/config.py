"""Worker simulator configuration parsed from CLI flags with environment defaults."""

from __future__ import annotations

import argparse
import os
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class WorkerConfig:
    rabbitmq_url: str
    fail_rate: float = 0.0
    min_delay_ms: int = 300
    max_delay_ms: int = 800
    duplicate_rate: float = 0.0
    out_of_order_rate: float = 0.0
    seed: int | None = None
    prefetch: int = 10

    def __post_init__(self) -> None:
        for name, val in (
            ("fail_rate", self.fail_rate),
            ("duplicate_rate", self.duplicate_rate),
            ("out_of_order_rate", self.out_of_order_rate),
        ):
            if not 0.0 <= val <= 1.0:
                raise ValueError(f"{name} must be between 0.0 and 1.0, got {val}")
        if self.min_delay_ms < 0 or self.max_delay_ms < self.min_delay_ms:
            raise ValueError(
                f"Invalid delay bounds: min={self.min_delay_ms}, max={self.max_delay_ms}"
            )


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    return float(raw) if raw is not None else default


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return int(raw) if raw is not None else default


def parse_worker_config(argv: list[str] | None = None) -> WorkerConfig:
    parser = argparse.ArgumentParser(description="Tenant provisioning worker simulator")
    parser.add_argument(
        "--rabbitmq-url",
        default=os.getenv(
            "RABBITMQ_URL",
            "amqp://controlplane:controlplane_dev_only@rabbitmq:5672/",
        ),
    )
    parser.add_argument(
        "--fail-rate",
        type=float,
        default=_env_float("WORKER_FAIL_RATE", 0.0),
        help="Probability [0.0, 1.0] that a task terminates as failed",
    )
    parser.add_argument(
        "--min-delay-ms",
        type=int,
        default=_env_int("WORKER_MIN_DELAY_MS", 300),
        help="Minimum simulated task duration in milliseconds",
    )
    parser.add_argument(
        "--max-delay-ms",
        type=int,
        default=_env_int("WORKER_MAX_DELAY_MS", 800),
        help="Maximum simulated task duration in milliseconds",
    )
    parser.add_argument(
        "--duplicate-rate",
        type=float,
        default=_env_float("WORKER_DUPLICATE_RATE", 0.0),
        help="Probability [0.0, 1.0] of delivering an identical duplicate progress event",
    )
    parser.add_argument(
        "--out-of-order-rate",
        type=float,
        default=_env_float("WORKER_OUT_OF_ORDER_RATE", 0.0),
        help="Probability [0.0, 1.0] of emitting terminal outcome before in_progress",
    )
    seed_env = os.getenv("WORKER_SEED")
    parser.add_argument(
        "--seed",
        type=int,
        default=int(seed_env) if seed_env is not None else None,
        help="Optional PRNG seed for deterministic simulations",
    )
    args = parser.parse_args(argv)
    return WorkerConfig(
        rabbitmq_url=args.rabbitmq_url,
        fail_rate=args.fail_rate,
        min_delay_ms=args.min_delay_ms,
        max_delay_ms=args.max_delay_ms,
        duplicate_rate=args.duplicate_rate,
        out_of_order_rate=args.out_of_order_rate,
        seed=args.seed,
    )
