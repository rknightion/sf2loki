"""Command-line entrypoint for the sf2loki service."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from functools import partial
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _pkg_version
from pathlib import Path

import uvloop
from pydantic import ValidationError

from sf2loki import __version__, configdoc
from sf2loki.app import App, without_telemetry
from sf2loki.config import EVENT_TYPE_WILDCARD, ConfigError, EventLogFileTypeConfig, load
from sf2loki.sinks.loki.labels import (
    ALLOWED_LABELS,
    RESERVED_STATIC_LABELS,
    LabelGuardError,
    guard_static_labels,
)
from sf2loki.sources.overlap import OverlapError


def _version() -> str:
    """The installed distribution version, falling back to the package constant
    when running from an uninstalled source tree."""
    try:
        return _pkg_version("sf2loki")
    except PackageNotFoundError:
        return __version__


_CONFIGDOC_RENDERERS = {
    "example": configdoc.example_yaml,
    "reference": configdoc.reference_markdown,
    "schema": configdoc.json_schema,
    "helm-values": configdoc.helm_values_config,
}

# Unified exit code for "the config is invalid" across every subcommand that
# validates config before doing anything else: --check, run, and backfill all
# return this on a config/wiring error (bad secrets, source overlap, org
# selection, etc.), so scripts can check for one code regardless of which
# entrypoint they invoke. `doctor` also returns this code when the config
# itself can't be loaded/selected (same "bad config" case), but keeps its own
# exit 1 for a check FAIL on an otherwise-valid config — a live-preflight
# health verdict, distinct from a config error (see doctor._CONFIG_ERROR_EXIT_CODE).
_CONFIG_ERROR_EXIT_CODE = 2

# Do not echo arbitrary strings supplied as label keys in config.
_STATIC_LABEL_ERROR = "sf2loki: invalid sink.loki.labels; supported static keys: " + ", ".join(
    sorted(ALLOWED_LABELS - RESERVED_STATIC_LABELS)
)


def _parse_backfill_event_types(value: str | None) -> list[str] | None:
    if value is None:
        return None
    try:
        names = [EventLogFileTypeConfig(name=part.strip()).name for part in value.split(",")]
    except ValidationError as exc:
        message = exc.errors(include_url=False)[0]["msg"]
        raise ConfigError(f"--event-types: {message}") from exc
    if EVENT_TYPE_WILDCARD in names and len(names) != 1:
        raise ConfigError(
            f"--event-types: {EVENT_TYPE_WILDCARD!r} cannot be combined with other entries"
        )
    return names


def main(argv: Sequence[str] | None = None) -> int:
    """Load config, build the app, and run it on the uvloop event loop."""
    parser = argparse.ArgumentParser(prog="sf2loki")
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {_version()}",
        help="Print the sf2loki version and exit.",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=None,
        help="Path to a YAML config file (env vars override; defaults apply if omitted).",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Validate the config and wiring (secrets, labels, source overlap) without "
        "making any network calls, then exit 0 (ok) or 2 (invalid config; same code "
        "as `run`/`backfill` on a config error).",
    )

    subparsers = parser.add_subparsers(dest="command")
    config_parser = subparsers.add_parser(
        "config", help="Print generated configuration documentation."
    )
    config_parser.add_argument(
        "kind",
        choices=["example", "reference", "schema", "helm-values"],
        help="Which artifact to print: an annotated example YAML, a Markdown "
        "reference, the JSON schema, or the Helm values config block.",
    )

    doctor_parser = subparsers.add_parser(
        "doctor",
        help="Live end-to-end preflight: auth, permissions, entitlements, Pub/Sub "
        "reachability, a Loki test write, and state-dir checks; prints a "
        "PASS/WARN/FAIL table and exits 1 on any FAIL.",
    )
    doctor_parser.add_argument(
        "--json",
        action="store_true",
        dest="json_output",
        help="Emit machine-readable JSON instead of the table (for CI).",
    )
    doctor_scope = doctor_parser.add_mutually_exclusive_group()
    doctor_scope.add_argument(
        "--org",
        default=None,
        help="For a multi-org config, which org to check (default: the first configured org).",
    )
    doctor_scope.add_argument(
        "--all-orgs",
        action="store_true",
        help="Check every configured org and run shared deployment checks once.",
    )

    backfill_parser = subparsers.add_parser(
        "backfill",
        help="One-shot historical EventLogFile backfill into Loki (resumable; uses "
        "a separate state file so it is safe alongside the running service).",
    )
    backfill_parser.add_argument(
        "--since",
        required=True,
        help="Start of the backfill window, YYYY-MM-DD (UTC, inclusive).",
    )
    backfill_parser.add_argument(
        "--until",
        default=None,
        help="End of the backfill window, YYYY-MM-DD (UTC, exclusive; default: now).",
    )
    backfill_parser.add_argument(
        "--event-types",
        default=None,
        help="Comma-separated ELF EventType names, or '*' alone to discover types for "
        "the selected interval (default: use config).",
    )
    backfill_parser.add_argument(
        "--interval",
        choices=["Daily", "Hourly"],
        default="Daily",
        help="Which ELF interval to backfill (Daily is complete per Salesforce docs).",
    )
    backfill_parser.add_argument(
        "--ingest-timestamps",
        action="store_true",
        help="Use ingest-time timestamps (event time preserved in structured metadata "
        'key event_time) instead of the default backfill="true" label strategy.',
    )
    backfill_parser.add_argument(
        "--concurrency",
        type=int,
        default=2,
        help=(
            "Maximum open files, including the file being pushed (spools roll to disk after "
            "8 MiB each; rows stream into one batch at a time)."
        ),
    )
    backfill_parser.add_argument(
        "--org",
        default=None,
        help="For a multi-org config, which org to backfill (default: the first "
        "configured org). Ignored for single-org configs.",
    )

    backfill_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Estimate remaining files, source CSV bytes and blob GETs "
        "without downloading or pushing.",
    )
    backfill_parser.add_argument(
        "--json",
        action="store_true",
        dest="json_output",
        help="Emit a machine-readable preview instead of the table (requires --dry-run).",
    )

    deadletter_parser = subparsers.add_parser(
        "deadletter", help="Inspect or replay locally captured Loki drops."
    )
    deadletter_subparsers = deadletter_parser.add_subparsers(
        dest="deadletter_command", required=True
    )
    deadletter_list = deadletter_subparsers.add_parser("list", help="List spool segments.")
    deadletter_replay = deadletter_subparsers.add_parser(
        "replay", help="Replay pending segments into their original Loki destinations."
    )
    deadletter_replay.add_argument(
        "files", type=Path, nargs="*", help="Pending files (all by default)."
    )
    deadletter_replay.add_argument(
        "--dry-run", action="store_true", help="Validate without sending."
    )
    for action in (deadletter_list, deadletter_replay):
        action.add_argument("--config", type=Path, default=argparse.SUPPRESS)

    state_parser = subparsers.add_parser(
        "state",
        help="Inspect/repair checkpoints in the configured state store (see "
        "docs/deployment/state.md for stuck-watermark recovery).",
    )
    state_subparsers = state_parser.add_subparsers(dest="state_command", required=True)
    state_force_help = (
        "Bypass the exclusive state-file lock and the HA refusal. "
        "Use only after stopping all daemons that share the state store."
    )

    state_show_parser = state_subparsers.add_parser(
        "show", help="Pretty-print checkpoints from the configured store (nothing is redacted)."
    )
    state_show_parser.add_argument(
        "--key",
        dest="key_glob",
        default="*",
        help="fnmatch glob to filter checkpoint keys (default: show all).",
    )
    state_show_parser.add_argument("--force", action="store_true", help=state_force_help)

    state_set_parser = state_subparsers.add_parser(
        "set", help="CAS-safe write of a single checkpoint key."
    )
    state_set_parser.add_argument("key")
    state_set_parser.add_argument("value")
    state_set_parser.add_argument("--force", action="store_true", help=state_force_help)

    state_delete_parser = state_subparsers.add_parser(
        "delete",
        help="Remove a checkpoint key so its source restarts from its preset/lookback.",
    )
    state_delete_parser.add_argument("key")
    state_delete_parser.add_argument("--force", action="store_true", help=state_force_help)

    state_export_parser = state_subparsers.add_parser(
        "export", help="Write checkpoints as a JSON object to stdout."
    )
    state_export_parser.add_argument("--force", action="store_true", help=state_force_help)

    state_import_parser = state_subparsers.add_parser(
        "import", help="Merge checkpoints from a JSON object on stdin."
    )
    state_import_parser.add_argument("--force", action="store_true", help=state_force_help)
    state_import_parser.add_argument(
        "--if-empty", action="store_true", help="Refuse if the store already contains checkpoints."
    )

    args = parser.parse_args(argv)

    if args.command == "config":
        sys.stdout.write(_CONFIGDOC_RENDERERS[args.kind]())
        return 0

    if args.command == "doctor":
        from sf2loki.doctor import run_doctor

        return uvloop.run(
            run_doctor(
                args.config, json_output=args.json_output, org_name=args.org, all_orgs=args.all_orgs
            )
        )

    if args.command == "backfill":
        if args.json_output and not args.dry_run:
            backfill_parser.error("--json requires --dry-run")
        from sf2loki.backfill import parse_backfill_date, run_backfill
        from sf2loki.config import as_single_org_view, resolve_loki_routes, select_org

        try:
            since = parse_backfill_date(args.since)
            until = parse_backfill_date(args.until) if args.until else None
            event_types = _parse_backfill_event_types(args.event_types)
            cfg = load(args.config)
            org, note = select_org(cfg, args.org)
            # Capture the org identity BEFORE as_single_org_view drops org.name,
            # so the backfill checkpoint key can be namespaced per org (#40).
            # The first configured org additionally falls back to the legacy
            # unprefixed key, mirroring the live daemon's OrgCheckpointView.
            resolved = cfg.resolved_orgs()
            org_name = org.name
            legacy_fallback = bool(resolved) and org.name == resolved[0].name
            loki_route = resolve_loki_routes(cfg).get(org_name)
            cfg = as_single_org_view(cfg, org)
        except (ConfigError, ValueError) as exc:
            print(f"sf2loki: {exc}", file=sys.stderr)
            return _CONFIG_ERROR_EXIT_CODE
        # Use the sink's own guard before starting backfill or creating clients.
        try:
            guard_static_labels(cfg.sink.loki.labels)
        except LabelGuardError:
            print(_STATIC_LABEL_ERROR, file=sys.stderr)
            return _CONFIG_ERROR_EXIT_CODE
        if note:
            print(f"sf2loki: {note}", file=sys.stderr)
        runner = (
            run_backfill if loki_route is None else partial(run_backfill, loki_route=loki_route)
        )
        return uvloop.run(
            runner(
                cfg,
                since=since,
                until=until,
                event_types=event_types,
                interval=args.interval,
                ingest_timestamps=args.ingest_timestamps,
                concurrency=args.concurrency,
                org_name=org_name,
                legacy_fallback=legacy_fallback,
                dry_run=args.dry_run,
                json_output=args.json_output,
            )
        )

    if args.command == "deadletter":
        from sf2loki.deadlettercmd import run_deadletter

        return uvloop.run(
            run_deadletter(
                args.config,
                command=args.deadletter_command,
                files=getattr(args, "files", []),
                dry_run=getattr(args, "dry_run", False),
            )
        )

    if args.command == "state":
        from sf2loki.statecmd import (
            run_state_delete,
            run_state_export,
            run_state_import,
            run_state_set,
            run_state_show,
        )

        if args.state_command == "show":
            return uvloop.run(run_state_show(args.config, key_glob=args.key_glob, force=args.force))
        if args.state_command == "set":
            return uvloop.run(run_state_set(args.config, args.key, args.value, force=args.force))
        if args.state_command == "export":
            return uvloop.run(run_state_export(args.config, force=args.force))
        if args.state_command == "import":
            return uvloop.run(
                run_state_import(args.config, if_empty=args.if_empty, force=args.force)
            )
        return uvloop.run(run_state_delete(args.config, args.key, force=args.force))

    if args.check:
        try:
            App.build(without_telemetry(load(args.config)))
        # Even unexpected build failures use the config-check exit code, not a traceback.
        except Exception as exc:  # noqa: BLE001
            print(f"config check FAILED: {exc}", file=sys.stderr)
            return _CONFIG_ERROR_EXIT_CODE
        print("config check OK")
        return 0

    try:
        cfg = load(args.config)
        app = App.build(cfg)
    except ConfigError as exc:
        # Operator-facing config problems get a clean message, not a traceback.
        print(f"sf2loki: {exc}", file=sys.stderr)
        return _CONFIG_ERROR_EXIT_CODE
    except LabelGuardError:
        print(_STATIC_LABEL_ERROR, file=sys.stderr)
        return _CONFIG_ERROR_EXIT_CODE
    except OverlapError:
        # The guard's raw details include config-supplied source identifiers.
        print(
            "sf2loki: source overlap would ingest duplicate events; enable each event "
            "category on only one source, or set sources.allow_overlap: true if intentional",
            file=sys.stderr,
        )
        return _CONFIG_ERROR_EXIT_CODE
    uvloop.run(app.run())
    return 0
