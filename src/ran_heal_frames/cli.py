"""CLI entrypoint providing demo, bench, fuzz, and serve subcommands."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Sequence

from ran_heal_frames.coordinator import (
    RanHealPipeline,
    run_batch_probe,
    run_benchmark,
    run_demo_workflow,
    run_fuzz_suite,
)
from ran_heal_frames.http_api import create_http_server


def default_data_dir() -> str:
    return os.environ.get("DATA_DIR") or os.path.join(
        tempfile.gettempdir(), "ran_heal_frames"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ran_heal_frames",
        description="RAN base-station self-healing SSE/JSON incremental parser and conflict gate",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run end-to-end RAN self-healing demonstration")
    p_demo.add_argument("--data-dir", default=default_data_dir(), help="SQLite WAL data directory")

    p_bench = sub.add_parser("bench", help="Benchmark streaming parse throughput and peak memory")
    p_bench.add_argument("--items", type=int, default=600, help="Number of SSE frames to benchmark")
    p_bench.add_argument("--data-dir", default=None, help="Optional data directory (defaults to tempdir)")

    p_fuzz = sub.add_parser("fuzz", help="Run arbitrary-split equivalence and adversarial fault fuzzing")
    p_fuzz.add_argument("--seed", type=int, default=42, help="Deterministic PRNG seed")
    p_fuzz.add_argument("--iterations", type=int, default=40, help="Number of split-equivalence rounds")
    p_fuzz.add_argument("--data-dir", default=None, help="Optional data directory")

    p_batch = sub.add_parser(
        "batch",
        help="Verify sealed batch conclusions: dependency cascade, partial release, shuffle/split equivalence and SLO",
    )
    p_batch.add_argument("--seed", type=int, default=42, help="Deterministic shuffle seed")
    p_batch.add_argument("--items", type=int, default=600, help="Synthetic batch size for adjudication perf")
    p_batch.add_argument("--data-dir", default=None, help="Optional data directory (defaults to tempdir)")

    p_serve = sub.add_parser("serve", help="Run ThreadingHTTPServer API")
    p_serve.add_argument("--host", default="0.0.0.0", help="Bind host")
    p_serve.add_argument("--port", type=int, default=8000, help="Bind port")
    p_serve.add_argument("--data-dir", default=default_data_dir(), help="SQLite WAL data directory")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        result = run_demo_workflow(Path(args.data_dir))
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result.get("ok") else 1

    if args.command == "bench":
        result = run_benchmark(items=args.items, data_dir=args.data_dir)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result.get("ok") else 1

    if args.command == "fuzz":
        result = run_fuzz_suite(
            seed=args.seed, iterations=args.iterations, data_dir=args.data_dir
        )
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result.get("ok") else 1

    if args.command == "batch":
        result = run_batch_probe(
            seed=args.seed, items=args.items, data_dir=args.data_dir
        )
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result.get("ok") else 1

    if args.command == "serve":
        pipeline = RanHealPipeline(Path(args.data_dir))
        server = create_http_server(args.host, args.port, pipeline)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            pipeline.close()
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
