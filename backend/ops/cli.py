"""CLI entry point for MinerU Tianshu Python Ops Control Plane.

Usage:
    PYTHONPATH=backend python -m ops.cli config show [--json]
    PYTHONPATH=backend python -m ops.cli config validate [--json]
    PYTHONPATH=backend python -m ops.cli config template
    PYTHONPATH=backend python -m ops.cli ports [--json]
    PYTHONPATH=backend python -m ops.cli supervise --dry-run [--mode unified|control|compute|node] [--json]
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Optional, Sequence

from ops.config import TianshuConfig
from ops.process import PortAllocator, PortAllocationError, default_port_in_use
from ops.supervisor import UnifiedSupervisor


def _format_config_human(cfg: TianshuConfig) -> str:
    env_state = "present" if cfg.tianshu_env_exists else "absent"
    toml_state = "present" if cfg.tianshu_toml_exists else "absent"
    dist_ready = "ready" if (Path(cfg.frontend_dist_dir) / "index.html").is_file() else "missing"
    lines = [
        "==============================================================",
        "  MinerU Tianshu - 当前生效配置",
        "==============================================================",
        f"  INSTANCE_ID         : {cfg.instance_id}",
        f"  PROJECT_ROOT        : {cfg.project_root}",
        f"  DATA_ROOT           : {cfg.data_root}",
        f"  RUNTIME_CONFIG_DIR  : {cfg.runtime_config_dir} (tianshu.env: {env_state}, tianshu.toml: {toml_state})",
        f"  DATABASE_PATH       : {cfg.database_path}",
        f"  ACTIVE_INDICES      : {cfg.active_indices} (vLLM={cfg.vllm_num_instances}, Worker={cfg.worker_num_instances})",
        (
            f"  PORTS               : API={cfg.api_port} (auto={'true' if cfg.api_port_auto else 'false'}), "
            f"Redis={cfg.redis_port} (aof={cfg.redis_appendonly}), vLLM={cfg.vllm_base_port}+, "
            f"Worker={cfg.worker_base_port}+, MCP={cfg.mcp_port}, "
            f"Frontend={cfg.frontend_port} ({cfg.frontend_mode})"
        ),
        f"  FRONTEND_DIST_DIR   : {cfg.frontend_dist_dir} ({dist_ready})",
        f"  VLLM_MODEL_PATH     : {cfg.vllm_model_path}",
        f"  ENABLED_ENGINES     : {cfg.enabled_engines}",
        f"  LOCAL_INPUT_ROOTS   : {cfg.allowed_local_input_roots or 'disabled'}",
        f"  LOG_ROTATE_MAX_BYTES: {cfg.log_rotate_max_bytes}",
        f"  STORAGE_LEDGER      : {cfg.mineru_pdf_ledger or 'disabled'}",
        f"  STORAGE_TOOLS       : {cfg.mineru_storage_tools}",
        "==============================================================",
    ]
    return "\n".join(lines)


def _cmd_config(args: argparse.Namespace) -> int:
    cfg = TianshuConfig.load()
    if args.config_action == "show":
        if args.json:
            print(json.dumps(cfg.to_dict(redact_secrets=not args.show_secrets), ensure_ascii=False, indent=2))
        else:
            print(_format_config_human(cfg))
        return 0

    if args.config_action == "validate":
        result = cfg.validate(check_filesystem=not args.no_fs_check)
        if args.json:
            print(json.dumps(result.to_dict(), ensure_ascii=False, indent=2))
        else:
            for warn in result.warnings:
                print(f"[WARN]  {warn}")
            for err in result.errors:
                print(f"[ERROR] {err}", file=sys.stderr)
            if result.ok:
                print(
                    f"[INFO]  配置校验通过 (instance={cfg.instance_id}, "
                    f"api_port={cfg.api_port}, indices={cfg.active_indices})"
                )
            else:
                print(f"[ERROR] 配置校验失败: {len(result.errors)} 项错误", file=sys.stderr)
        return 0 if result.ok else 1

    if args.config_action == "template":
        print(cfg.render_env_template(), end="")
        return 0

    print(f"[ERROR] 未知 config 子命令: {args.config_action}", file=sys.stderr)
    return 1


def _cmd_ports(args: argparse.Namespace) -> int:
    cfg = TianshuConfig.load()
    port_map = PortAllocator.port_map(cfg)
    conflicts = PortAllocator.find_static_conflicts(cfg)
    persisted = None
    record_error = None
    try:
        rec = PortAllocator.load_api_port_record(Path(cfg.runtime_config_dir))
        if rec is not None:
            persisted = {"requested": rec[0], "selected": rec[1]}
    except PortAllocationError as exc:
        record_error = str(exc)

    listening: dict[str, bool] = {}
    if args.probe:
        listening["api"] = default_port_in_use(cfg.api_port)
        listening["mcp"] = default_port_in_use(cfg.mcp_port)
        listening["redis"] = default_port_in_use(cfg.redis_port)
        for idx in cfg.active_index_list:
            listening[f"worker-{idx}"] = default_port_in_use(cfg.worker_base_port + idx)
            if not cfg.external_vllm_enabled:
                listening[f"vllm-{idx}"] = default_port_in_use(cfg.vllm_base_port + idx)

    payload = {
        "instance_id": cfg.instance_id,
        "ports": port_map,
        "reserved_non_api_ports": sorted(PortAllocator.reserved_non_api_ports(cfg)),
        "api_port_auto": cfg.api_port_auto,
        "persisted_api_port": persisted,
        "record_error": record_error,
        "conflicts": conflicts,
        "ok": len(conflicts) == 0 and record_error is None,
    }
    if args.probe:
        payload["listening"] = listening

    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print(f"Instance : {cfg.instance_id}")
        print(f"API      : {cfg.api_port} (auto={'true' if cfg.api_port_auto else 'false'})")
        print(f"MCP      : {cfg.mcp_port}")
        print(f"Frontend : {cfg.frontend_port} ({cfg.frontend_mode})")
        print(f"Redis    : {cfg.redis_port} (enabled={'true' if cfg.redis_enabled else 'false'})")
        vllm_map = port_map["vllm"]
        worker_map = port_map["worker"]
        print(f"vLLM     : {vllm_map if vllm_map else 'external'}")
        print(f"Workers  : {worker_map}")
        if persisted:
            print(f"Recorded : requested={persisted['requested']} selected={persisted['selected']}")
        if record_error:
            print(f"[ERROR] {record_error}", file=sys.stderr)
        for conflict in conflicts:
            print(f"[ERROR] {conflict}", file=sys.stderr)

    return 0 if payload["ok"] else 1


def _cmd_supervise(args: argparse.Namespace) -> int:
    cfg = TianshuConfig.load()
    supervisor = UnifiedSupervisor(
        cfg,
        mode=args.mode,
        dry_run=args.dry_run,
    )
    if args.dry_run:
        events = supervisor.run(max_cycles=1, poll_interval=0.0)
        output = {
            **supervisor.plan_summary(),
            "events": [ev.to_dict() for ev in events],
        }
        if args.json:
            print(json.dumps(output, ensure_ascii=False, indent=2))
        else:
            print(
                f"UnifiedSupervisor dry-run (instance={cfg.instance_id}, "
                f"mode={args.mode}, lock={supervisor.lock_path})"
            )
            for target_info in output["targets"]:
                rt = target_info["runtime"]
                print(
                    f"  - {target_info['name']:12s} [{target_info['kind']}] "
                    f"port={target_info['port'] or '-'} status={rt['status']} ({rt['last_reason']})"
                )
        return 0

    print(
        "[ERROR] Active supervision requires managed lifecycle hooks; use --dry-run or scripts/tianshu.sh supervise.",
        file=sys.stderr,
    )
    return 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m ops.cli",
        description="MinerU Tianshu modular Python ops control plane",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    # config
    cfg_parser = subparsers.add_parser("config", help="Inspect, validate, or generate configuration")
    cfg_sub = cfg_parser.add_subparsers(dest="config_action", required=True)

    show_p = cfg_sub.add_parser("show", help="Show effective configuration")
    show_p.add_argument("--json", action="store_true", help="Emit JSON output")
    show_p.add_argument("--show-secrets", action="store_true", help="Do not redact secrets")
    show_p.set_defaults(handler=_cmd_config)

    val_p = cfg_sub.add_parser("validate", help="Validate configuration and environment dependencies")
    val_p.add_argument("--json", action="store_true", help="Emit JSON output")
    val_p.add_argument(
        "--no-fs-check",
        action="store_true",
        help="Validate syntax/ports/indices without checking host filesystem paths",
    )
    val_p.set_defaults(handler=_cmd_config)

    tpl_p = cfg_sub.add_parser("template", help="Print a portable tianshu.env template")
    tpl_p.set_defaults(handler=_cmd_config)

    # ports
    ports_p = subparsers.add_parser("ports", help="Display effective port allocations and conflicts")
    ports_p.add_argument("--json", action="store_true", help="Emit JSON output")
    ports_p.add_argument("--probe", action="store_true", help="Also probe local TCP listeners")
    ports_p.set_defaults(handler=_cmd_ports)

    # supervise
    sup_p = subparsers.add_parser("supervise", help="Unified supervisor control and dry-run planning")
    sup_p.add_argument(
        "--dry-run",
        action="store_true",
        help="Evaluate targets and emit supervision plan without mutating processes",
    )
    sup_p.add_argument(
        "--mode",
        choices=("unified", "control", "compute", "node"),
        default="unified",
        help="Supervision scope",
    )
    sup_p.add_argument("--json", action="store_true", help="Emit JSON output")
    sup_p.set_defaults(handler=_cmd_supervise)

    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.handler(args))


if __name__ == "__main__":
    raise SystemExit(main())
