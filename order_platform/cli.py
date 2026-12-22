"""Operator CLI for the persisted dead-letter queue and event store.

    python3 -m order_platform.cli --db orders.db dlq list
    python3 -m order_platform.cli --db orders.db dlq show 3
    python3 -m order_platform.cli --db orders.db dlq replay 3
    python3 -m order_platform.cli --db orders.db dlq replay --all
    python3 -m order_platform.cli --db orders.db events order-42
    python3 -m order_platform.cli --db orders.db outbox

Replay re-queues the event into the outbox (original event id and
sequence preserved); the next relay run republishes it and idempotent
consumers absorb it if they had in fact applied it before failing.
"""
from __future__ import annotations

import argparse
import json
import sys

from .sqlite_store import SqliteStore


def _cmd_dlq_list(store: SqliteStore, args) -> int:
    letters = store.dead_letters(include_replayed=args.all)
    if not letters:
        print("dead-letter queue is empty")
        return 0
    print(f"{'id':>4}  {'topic':<10} {'aggregate':<16} {'type':<22} "
          f"{'attempts':>8}  last error")
    for letter in letters:
        event = json.loads(letter["event_json"])
        state = " (replayed)" if letter["replayed_at"] else ""
        print(f"{letter['id']:>4}  {letter['topic']:<10} "
              f"{event['aggregate_id']:<16} {event['type']:<22} "
              f"{letter['attempts']:>8}  {letter['last_error']}{state}")
    return 0


def _cmd_dlq_show(store: SqliteStore, args) -> int:
    for letter in store.dead_letters(include_replayed=True):
        if letter["id"] == args.id:
            print(json.dumps({**letter,
                              "event": json.loads(letter["event_json"])},
                             indent=2, sort_keys=True))
            return 0
    print(f"no dead letter with id {args.id}", file=sys.stderr)
    return 1


def _cmd_dlq_replay(store: SqliteStore, args) -> int:
    if args.all:
        ids = [letter["id"] for letter in store.dead_letters()]
    elif args.id is not None:
        ids = [args.id]
    else:
        print("give a dead-letter id or --all", file=sys.stderr)
        return 2
    replayed = sum(1 for letter_id in ids
                   if store.replay_dead_letter(letter_id))
    print(f"re-queued {replayed} dead letter(s) into the outbox; "
          "the relay will republish on its next run")
    return 0 if replayed == len(ids) else 1


def _cmd_events(store: SqliteStore, args) -> int:
    events = store.events_for(args.aggregate_id)
    if not events:
        print(f"no events stored for {args.aggregate_id}")
        return 0
    for event in events:
        print(f"  seq={event.sequence:<3} {event.type:<28} "
              f"id={event.event_id[:12]} payload={event.payload}")
    return 0


def _cmd_outbox(store: SqliteStore, args) -> int:
    print(f"outbox depth (unpublished): {store.outbox_depth()}")
    for row in store.unpublished(limit=20):
        print(f"  {row.topic} {row.event.type} "
              f"aggregate={row.event.aggregate_id} seq={row.event.sequence} "
              f"attempts={row.publish_attempts}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="order_platform.cli",
                                     description=__doc__)
    parser.add_argument("--db", required=True,
                        help="path to the SQLite store file")
    sub = parser.add_subparsers(dest="command", required=True)

    dlq = sub.add_parser("dlq", help="inspect / replay dead letters")
    dlq_sub = dlq.add_subparsers(dest="dlq_command", required=True)
    list_p = dlq_sub.add_parser("list")
    list_p.add_argument("--all", action="store_true",
                        help="include already-replayed letters")
    list_p.set_defaults(func=_cmd_dlq_list)
    show_p = dlq_sub.add_parser("show")
    show_p.add_argument("id", type=int)
    show_p.set_defaults(func=_cmd_dlq_show)
    replay_p = dlq_sub.add_parser("replay")
    replay_p.add_argument("id", type=int, nargs="?")
    replay_p.add_argument("--all", action="store_true")
    replay_p.set_defaults(func=_cmd_dlq_replay)

    events_p = sub.add_parser("events", help="ordered stream for an order")
    events_p.add_argument("aggregate_id")
    events_p.set_defaults(func=_cmd_events)

    outbox_p = sub.add_parser("outbox", help="unpublished outbox rows")
    outbox_p.set_defaults(func=_cmd_outbox)

    args = parser.parse_args(argv)
    store = SqliteStore(args.db)
    try:
        return args.func(store, args)
    finally:
        store.close()


if __name__ == "__main__":
    raise SystemExit(main())
