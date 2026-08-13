from __future__ import annotations

import argparse
import asyncio
import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import aiohttp

from .benchmark import run_benchmarks
from .config import load_config, runtime_config
from .plivo import validate_fixtures
from .report import text_report, write_report
from .runtime import Runtime, RuntimeConfig
from .simulator import run_simulator
from .trace import TraceError, export_trace, inspect_trace, replay_decision, verify_trace
from .transport import WebRuntimeServer

ROOT = Path(__file__).resolve().parents[2]


def _free_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = int(sock.getsockname()[1])
    sock.close()
    return port


def _db_path(run_dir: Path) -> Path:
    run_dir.mkdir(parents=True, exist_ok=True)
    return run_dir / "session.sqlite3"


async def _serve_async(args: argparse.Namespace) -> int:
    run_dir = Path(args.run_dir)
    config_data = load_config(args.config) if args.config else {}
    config = (
        runtime_config(config_data, privacy=args.privacy)
        if config_data
        else RuntimeConfig(privacy=args.privacy)
    )
    runtime = Runtime(_db_path(run_dir), config=config)
    server = WebRuntimeServer(runtime, host=args.host, port=args.port)
    await server.start()
    print(
        json.dumps(
            {"ready": True, "host": args.host, "port": args.port, "db": str(_db_path(run_dir))}
        ),
        flush=True,
    )
    try:
        await asyncio.Event().wait()
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        await server.stop()
    return 0


def cmd_serve(args: argparse.Namespace) -> int:
    return asyncio.run(_serve_async(args))


def _spawn_server(port: int, run_dir: Path) -> subprocess.Popen[str]:
    env = os.environ.copy()
    src = str(ROOT / "src")
    env["PYTHONPATH"] = src + os.pathsep + env.get("PYTHONPATH", "")
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "voiceweave",
            "serve",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--run-dir",
            str(run_dir),
            "--privacy",
            "full",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )


def _run_sim_subprocess(
    port: int, capture: Path, seed: int, adapter: str
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    src = str(ROOT / "src")
    env["PYTHONPATH"] = src + os.pathsep + env.get("PYTHONPATH", "")
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "voiceweave.simulator",
            "--url",
            f"ws://127.0.0.1:{port}/v1/stream",
            "--adapter",
            adapter,
            "--capture",
            str(capture),
            "--seed",
            str(seed),
        ],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
        check=False,
    )


def cmd_demo(args: argparse.Namespace) -> int:
    if args.scenario != "parcel-reschedule":
        print(f"unknown demo scenario: {args.scenario}", file=sys.stderr)
        return 3
    artifacts = Path(args.artifacts)
    artifacts.mkdir(parents=True, exist_ok=True)
    port = _free_port()
    server = _spawn_server(port, artifacts)
    started = False
    try:
        deadline = time.time() + 10
        while time.time() < deadline:
            if server.poll() is not None:
                details = server.stderr.read() if server.stderr else ""
                raise RuntimeError(f"server exited: {details}")
            if server.stdout and server.stdout.readline().strip():
                started = True
                break
        if not started:
            raise RuntimeError("server did not become ready")
        result = _run_sim_subprocess(port, artifacts / "simulator", args.seed, "native")
        if result.returncode != 0:
            print(result.stdout, file=sys.stderr)
            print(result.stderr, file=sys.stderr)
            return 2
        db = artifacts / "session.sqlite3"
        verification = verify_trace(db)
        replay = replay_decision(db)
        if not verification["ok"] or not replay["ok"]:
            return 4
        report = write_report(db, artifacts)
        run_metadata = {
            "schema_version": 1,
            "seed": args.seed,
            "scenario": args.scenario,
            "adapter": "native",
            "trace_verification": verification,
            "decision_replay": replay,
        }
        (artifacts / "run.json").write_text(
            json.dumps(run_metadata, indent=2, sort_keys=True), encoding="utf-8"
        )
        print("VoiceWeave demo complete")
        print(
            "negotiated media -> transcript partial/final -> first token/audio -> barge-in -> output.clear -> one local mutation -> suspend/resume -> handoff/end"
        )
        print(text_report(report))
        print(f"artifacts={artifacts}")
        return 0
    finally:
        if args.keep_server and server.poll() is None:
            print(f"server_pid={server.pid}")
        elif server.poll() is None:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()


def cmd_trace(args: argparse.Namespace) -> int:
    try:
        result: Any
        if args.trace_command == "verify":
            result = verify_trace(args.db, args.session)
        elif args.trace_command == "inspect":
            result = inspect_trace(
                args.db,
                session_id=args.session,
                json_mode=args.json,
                turns=args.turns,
                tools=args.tools,
                failures=args.failures,
            )
        else:
            store_out = Path(args.out)
            result = export_trace(
                args.db,
                store_out,
                session_id=args.session,
                format_=args.format,
                privacy=args.privacy,
            )
        if isinstance(result, str):
            print(result)
        else:
            print(json.dumps(result, indent=2, sort_keys=True))
        if isinstance(result, dict):
            return 0 if result.get("ok", True) else 4
        return 0
    except (TraceError, OSError) as exc:
        print(str(exc), file=sys.stderr)
        return 4


def cmd_replay(args: argparse.Namespace) -> int:
    try:
        result: Any
        if args.mode == "decision":
            result = replay_decision(args.db, args.session)
        elif args.mode == "audit":
            result = inspect_trace(args.db, session_id=args.session)
        else:
            result = {
                "ok": False,
                "message": "media replay requires retained audio; repository fixtures are validated by the simulator",
            }
        if args.out:
            Path(args.out).write_text(
                result if isinstance(result, str) else json.dumps(result, indent=2),
                encoding="utf-8",
            )
        print(result if isinstance(result, str) else json.dumps(result, indent=2, sort_keys=True))
        return 0 if not isinstance(result, dict) or result.get("ok", False) else 4
    except TraceError as exc:
        print(str(exc), file=sys.stderr)
        return 4


def cmd_report(args: argparse.Namespace) -> int:
    report = write_report(args.db, Path(args.out).parent if args.out else None)
    if args.out:
        Path(args.out).write_text(
            json.dumps(report, indent=2, sort_keys=True)
            if args.format == "json"
            else text_report(report) + "\n",
            encoding="utf-8",
        )
    else:
        print(
            json.dumps(report, indent=2, sort_keys=True)
            if args.format == "json"
            else text_report(report)
        )
    return 0


def cmd_bench(args: argparse.Namespace) -> int:
    result = run_benchmarks(args.suite, args.seed, args.out)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result.get("ok") else 2


def cmd_sim(args: argparse.Namespace) -> int:
    if args.scenario != "parcel-reschedule":
        print(f"unknown simulator scenario: {args.scenario}", file=sys.stderr)
        return 3
    if args.adapter != "native":
        print(
            "the Plivo boundary is validated offline with 'plivo validate-fixtures'; "
            "sim run supports the native VW/1 wire only",
            file=sys.stderr,
        )
        return 3
    result = asyncio.run(run_simulator(args.url, args.adapter, args.capture, args.seed))
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


async def _operator_async(args: argparse.Namespace) -> int:
    token = os.environ.get(args.token_env)
    if not token:
        print(f"operator token environment variable is not set: {args.token_env}", file=sys.stderr)
        return 3
    headers = {"Authorization": f"Bearer {token}"}
    async with (
        aiohttp.ClientSession(headers=headers) as session,
        session.ws_connect(args.url) as ws,
    ):
        request_id = "operator_cli_hello"
        await ws.send_json(
            {
                "v": 1,
                "type": "operator.hello",
                "request_id": request_id,
                "payload": {"operator_id": args.operator_id},
            }
        )
        ready = await ws.receive_json()
        if ready.get("type") != "operator.ready":
            print(json.dumps(ready, sort_keys=True), file=sys.stderr)
            return 3
        print(json.dumps(ready, sort_keys=True))
        if args.session:
            await ws.send_json(
                {
                    "v": 1,
                    "type": "handoff.subscribe",
                    "request_id": "operator_cli_subscribe",
                    "payload": {"session_id": args.session},
                }
            )
            offer = await ws.receive_json()
            print(json.dumps(offer, sort_keys=True))
            if args.accept and offer.get("type") == "handoff.offer":
                payload = offer["payload"]
                await ws.send_json(
                    {
                        "v": 1,
                        "type": "handoff.accept",
                        "request_id": "operator_cli_accept",
                        "payload": {
                            "handoff_id": payload["handoff_id"],
                            "summary_version": payload["summary_version"],
                        },
                    }
                )
                accepted = await ws.receive_json()
                print(json.dumps(accepted, sort_keys=True))
                return 0 if accepted.get("type") == "handoff.accepted" else 4
    return 0


def cmd_operator(args: argparse.Namespace) -> int:
    return asyncio.run(_operator_async(args))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="voiceweave", description="Deterministic interruptible voice-session runtime"
    )
    sub = parser.add_subparsers(dest="command", required=True)
    serve = sub.add_parser("serve")
    serve.add_argument("--config")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8765)
    serve.add_argument("--run-dir", default="runs/server")
    serve.add_argument("--privacy", choices=["full", "redacted", "digest_only"], default="redacted")
    serve.set_defaults(func=cmd_serve)
    demo = sub.add_parser("demo")
    demo.add_argument("--scenario", default="parcel-reschedule")
    demo.add_argument("--seed", type=int, default=7)
    demo.add_argument("--artifacts", default="runs/demo")
    demo.add_argument("--keep-server", action="store_true")
    demo.set_defaults(func=cmd_demo)
    sim = sub.add_parser("sim")
    simsub = sim.add_subparsers(dest="sim_command", required=True)
    simrun = simsub.add_parser("run")
    simrun.add_argument("scenario")
    simrun.add_argument("--url", required=True)
    simrun.add_argument("--adapter", choices=["native", "plivo"], default="native")
    simrun.add_argument("--seed", type=int, default=7)
    simrun.add_argument("--capture")
    simrun.set_defaults(func=cmd_sim)
    operator = sub.add_parser("operator")
    operator.add_argument("--url", required=True)
    operator.add_argument("--operator-id", default="operator")
    operator.add_argument("--token-env", default="VOICEWEAVE_OPERATOR_TOKEN")
    operator.add_argument("--session")
    operator.add_argument("--accept", action="store_true")
    operator.set_defaults(func=cmd_operator)
    trace = sub.add_parser("trace")
    tracesub = trace.add_subparsers(dest="trace_command", required=True)
    for command in ("inspect", "verify", "export"):
        item = tracesub.add_parser(command)
        item.add_argument("db")
        item.add_argument("--session")
        if command == "inspect":
            item.add_argument("--turns", action="store_true")
            item.add_argument("--tools", action="store_true")
            item.add_argument("--failures", action="store_true")
            item.add_argument("--json", action="store_true")
        if command == "verify":
            pass
        if command == "export":
            item.add_argument("--format", choices=["jsonl", "summary"], default="jsonl")
            item.add_argument("--out", required=True)
            item.add_argument("--privacy", default="redacted")
        item.set_defaults(func=cmd_trace)
    replay = sub.add_parser("replay")
    replay.add_argument("db")
    replay.add_argument("--mode", choices=["decision", "audit", "media"], required=True)
    replay.add_argument("--session")
    replay.add_argument("--out")
    replay.set_defaults(func=cmd_replay)
    bench = sub.add_parser("bench")
    bench.add_argument(
        "--suite",
        choices=["conformance", "wall", "operational", "audit", "all"],
        default="all",
    )
    bench.add_argument("--seed", type=int, default=7)
    bench.add_argument("--out", default="runs/bench")
    bench.set_defaults(func=cmd_bench)
    report = sub.add_parser("report")
    report.add_argument("db")
    report.add_argument("--format", choices=["text", "json"], default="text")
    report.add_argument("--out")
    report.set_defaults(func=cmd_report)
    plivo = sub.add_parser("plivo")
    ps = plivo.add_subparsers(dest="plivo_command", required=True)
    validate = ps.add_parser("validate-fixtures")
    validate.add_argument("directory")
    validate.set_defaults(
        func=lambda a: (print(json.dumps(validate_fixtures(a.directory), indent=2)), 0)[1]
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        result = args.func(args)
        return int(result) if result is not None else 0
    except KeyboardInterrupt:
        return 130
    except Exception as exc:  # noqa: BLE001 - stable CLI process boundary
        print(f"internal failure: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 5
