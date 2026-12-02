"""Command line for offline scenarios and the explicit QA run against deal 31."""

import argparse
import json
import os
from collections import Counter
from pathlib import Path

from .adapters.bitrix import BitrixError
from .adapters.e2e import run_live, run_offline
from .adapters.inbound_mock import run_inbound_mock
from .adapters.mock import mock_events
from .adapters.outbound_mock import run_outbound_mock
from .adapters.postcall_mock import run_postcall_mock
from .config import load_settings
from .core.events import Disposition, EventInbox


def main() -> int:
    """Run the deterministic scenario and return a smoke-check exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command", choices=["mock", "inbound-mock", "outbound-mock", "postcall-mock", "e2e"]
    )
    parser.add_argument(
        "--mode",
        choices=["happy_path", "duplicate", "failure_and_recovery", "notification_recovery"],
    )
    parser.add_argument("--direction", choices=["inbound", "outbound"])
    parser.add_argument("--live", action="store_true")
    args = parser.parse_args()
    if args.command == "e2e":
        if not args.live:
            offline = run_offline(args.mode or "happy_path", args.direction or "outbound")
            print(json.dumps(offline, sort_keys=True))
            return int(
                offline["final_sqlite"] != ("remote", "remote")
                or offline["field_mutations"] != 1
                or offline["comments"] != 1
                or offline["notifications"] != 1
            )
        if args.direction == "inbound" or args.mode not in (None, "happy_path"):
            parser.error("--live supports the outbound happy_path fixture")
        try:
            path = Path(os.environ["LOCALAPPDATA"]) / "b24-voice-bridge" / "e2e-deal-31.sqlite3"
            live = run_live(load_settings(), path)
        except (BitrixError, KeyError, OSError, ValueError):
            parser.exit(2, "live QA configuration or ledger unavailable\n")
        print(json.dumps(live, sort_keys=True))
        return int(live["status"] not in ("applied", "duplicate"))
    if args.mode or args.direction or args.live:
        parser.error("--mode, --direction and --live require e2e")
    try:
        settings = load_settings()
    except ValueError:
        parser.exit(2, "invalid B24VB configuration\n")

    if args.command == "postcall-mock":
        postcall = run_postcall_mock(settings.scope)
        print(json.dumps(postcall, sort_keys=True))
        return int(
            postcall
            != {
                "applied": 2,
                "duplicate": 2,
                "mutations": 2,
                "processing.failed": 1,
                "summary.ready": 1,
                "transcript.ready": 1,
            }
        )

    if args.command == "inbound-mock":
        result = run_inbound_mock(settings.scope)
        print(json.dumps(result, sort_keys=True))
        return int(
            result
            != {
                "receipts": {"accepted": 28, "duplicate": 14},
                "routes": {"callback_queue": 1, "operator": 6},
                "reasons": {
                    "processing_error": 2,
                    "request_callback": 1,
                    "requested": 1,
                    "timeout": 1,
                    "unknown_intent": 2,
                },
            }
        )

    if args.command == "outbound-mock":
        outbound = run_outbound_mock(settings.scope)
        print(json.dumps(outbound, sort_keys=True))
        return int(
            outbound
            != {
                "queued": 5,
                "receipts": {"accepted": 11, "duplicate": 17, "conflict": 5, "ineligible": 1},
                "outcomes": {
                    "confirmed": 1,
                    "declined": 1,
                    "gateway_error": 1,
                    "no_answer": 1,
                    "rescheduled": 1,
                    "timeout": 1,
                },
            }
        )

    events = mock_events(settings.scope)
    inbox = EventInbox(settings.scope)
    counts: Counter[Disposition] = Counter(inbox.accept(event) for event in (*events, events[0]))
    print(json.dumps(counts, sort_keys=True))
    return int(counts != {"accepted": len(events), "duplicate": 1})


if __name__ == "__main__":
    raise SystemExit(main())
