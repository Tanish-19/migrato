import argparse
from dataclasses import replace
import json
from pathlib import Path
import time

from migrato.config import load
from migrato.db import mysql, postgres
from migrato.demo import Workload, seed


def main():
    parser = argparse.ArgumentParser(description="Seed or run the Migrato shop workload")
    parser.add_argument("mode", choices=["seed", "run"])
    parser.add_argument("--config", type=Path, default=Path("migrato.yml"))
    parser.add_argument("--compose", action="store_true")
    parser.add_argument("--rows", type=int, default=10000)
    parser.add_argument("--rate", type=float, default=25)
    parser.add_argument("--transactions", type=int, default=0, help="Zero runs until stopped")
    args = parser.parse_args()
    cfg = load(Path("configs/example.yml") if args.compose else args.config)
    if args.compose:
        cfg = replace(cfg, data={
            **cfg.data, "source": {**cfg.source, "host": "mysql", "port": 3306},
            "target": {**cfg.target, "host": "postgres", "port": 5432},
        })
    with mysql(cfg) as source:
        if args.mode == "seed":
            print(json.dumps(seed(source, args.rows, cfg.batch_size)))
            return
        workload = Workload()
        with postgres(cfg) as pg:
            while not args.transactions or workload.completed < args.transactions:
                started = time.monotonic()
                backend = workload.transaction(source, pg, cfg)
                if workload.completed % 100 == 0 or args.transactions:
                    print(json.dumps({"backend": backend, "completed": workload.completed}), flush=True)
                time.sleep(max(0, 1 / args.rate - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
