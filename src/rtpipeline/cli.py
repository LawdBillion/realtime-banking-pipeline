"""`rtp` command line.

  rtp init-ref        generate the account master (+ withheld accounts that arrive later) and load the initial master
  rtp produce         generate events -> file landing dir or Kafka (fault injection, rate, ground-truth manifest)
  rtp stream          PySpark Structured Streaming job (--source files|kafka, --once or continuous)
  rtp replay          same engine WITHOUT Spark over landing files (fast local runs)
  rtp topics          create the Kafka event + dead-letter topics (needs a broker)
  rtp refdata load    load accounts from CSV into the account master (upsert)
  rtp dlq ...         failed-event management: summary | list | retry | discard | export
  rtp health          health checks (exit 0 OK, 1 WARN, 2 CRITICAL)
  rtp dashboard       write the monitoring dashboard HTML        rtp serve   live dashboard + /api/health
  rtp reconcile       batch recompute from raw vs the streaming tables
  rtp sync | sql | status | demo
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd

from rtpipeline import dlq as D
from rtpipeline import tables as T
from rtpipeline.config import Settings
from rtpipeline.engine import Engine, JsonState
from rtpipeline.generator import FaultRates, Generator, SimClock, make_accounts
from rtpipeline.monitoring import dashboard as DASH
from rtpipeline.monitoring import health as H
from rtpipeline.producer import FileSink, KafkaSink, produce, write_manifest
from rtpipeline.reconcile import reconcile as do_reconcile
from rtpipeline.warehouse import Warehouse

ROOT = Path(__file__).resolve().parents[2]


def _engine(s: Settings, warehouse: bool = True) -> Engine:
    wh = None
    if warehouse:
        try:
            wh = Warehouse.from_url(s.warehouse_url)
        except Exception as e:   # noqa: BLE001
            logging.getLogger(__name__).warning("warehouse unavailable (%s); continuing with the lake only", e)
    return Engine(s, warehouse=wh)


def _print_df(df: pd.DataFrame, n: int = 30) -> None:
    print(df.head(n).to_string(index=False) if len(df) else "(none)")


# ------------------------------------------------------------------ commands
def cmd_init_ref(a, s: Settings) -> None:
    initial, late = make_accounts(a.accounts, a.seed, a.withheld_share)
    s.ref_dir.mkdir(parents=True, exist_ok=True)
    initial.to_csv(s.ref_dir / "accounts_initial.csv", index=False)
    late.to_csv(s.ref_dir / "accounts_late.csv", index=False)
    eng = _engine(s)
    eng.store.upsert(T.ACCOUNTS, initial)
    if eng.warehouse:
        eng.warehouse.upsert(T.ACCOUNTS, initial)
    print(f"account master: {len(initial)} loaded; {len(late)} withheld in {s.ref_dir / 'accounts_late.csv'} "
          f"(events for them fail as unknown_account until `rtp refdata load` runs)")


def cmd_topics(a, s: Settings) -> None:
    """Create the event topic and the dead-letter topic (idempotent). Not yet run against a real broker."""
    for t in (s.kafka_topic, s.kafka_dlq_topic):
        KafkaSink(s.kafka_bootstrap, t, producer=object()).ensure_topic()
        print(f"topic ready: {t}")


def cmd_refdata(a, s: Settings) -> None:
    df = pd.read_csv(a.file, dtype=str)
    df["opened_at"] = pd.to_datetime(df["opened_at"], utc=True)
    eng = _engine(s)
    eng.store.upsert(T.ACCOUNTS, df.drop_duplicates("account_id"))
    if eng.warehouse:
        eng.warehouse.upsert(T.ACCOUNTS, df.drop_duplicates("account_id"))
    print(f"loaded {len(df)} accounts from {a.file}")


def cmd_produce(a, s: Settings) -> None:
    eng = Engine(s)
    accounts = eng.store.read(T.ACCOUNTS)
    if accounts.empty:
        sys.exit("no account master - run `rtp init-ref` first")
    late_f = s.ref_dir / "accounts_late.csv"
    late = pd.read_csv(late_f, dtype=str) if late_f.exists() else accounts.iloc[0:0]
    st_file = JsonState(s.sim_dir / "producer_state.json")
    run = int(st_file.load().get("run", 0)) + 1
    st_file.save({"run": run})
    n = a.count
    if a.realtime:
        clock, n = (lambda: datetime.now(UTC)), (a.count if a.count else int(a.rate * a.duration))
    else:
        clock = SimClock(datetime.now(UTC) - timedelta(milliseconds=a.count * a.step_ms), a.step_ms)
    gen = Generator(accounts[["account_id", "customer_id", "opened_at"]], late[["account_id", "customer_id"]] if len(late) else late,
                    seed=a.seed + run, rates=FaultRates().scaled(a.fault_scale), clock=clock, id_prefix=f"T{run:03d}")
    events = list(gen.stream(n)) if not a.realtime else None
    if a.sink == "kafka":
        sink = KafkaSink(s.kafka_bootstrap, s.kafka_topic)
        sink.ensure_topic()
    else:
        sink = FileSink(s.landing, prefix=f"run{run:03d}")
    if events is None:     # real-time: generate lazily while pacing
        counted: list = []
        def lazy():
            for e in gen.stream(n):
                counted.append(e)
                yield e
        res = produce(lazy(), sink, a.batch_size, rate=a.rate)
        events = counted
    else:
        res = produce(events, sink, a.batch_size, rate=a.rate)
    counts = write_manifest(events, s.sim_dir / f"manifest_run{run:03d}.jsonl")
    tot_f = s.sim_dir / "expected_counts.json"
    tot = json.loads(tot_f.read_text()) if tot_f.exists() else {}
    for k, v in counts.items():
        tot[k] = tot.get(k, 0) + v
    tot_f.write_text(json.dumps(tot, indent=2, sort_keys=True))
    print(json.dumps({**res, "run": run, "injected": counts}, indent=2))


def cmd_stream(a, s: Settings) -> None:
    from rtpipeline.spark_stream import run_stream
    dlq_sink = None
    eng = _engine(s)
    if a.source == "kafka":
        dlq_sink = KafkaSink(s.kafka_bootstrap, s.kafka_dlq_topic, client_id="rt-dlq-publisher")
        eng.dlq_sink = dlq_sink
    res = run_stream(s, a.source, once=not a.continuous, interval_s=a.interval, engine=eng, windows=not a.no_windows)
    for b in res["batches"]:
        print(f"{b.batch_key}: in={b.rows_in} valid={b.rows_valid} failed={b.rows_failed} dup={b.rows_duplicate} late={b.rows_late} {b.seconds}s")
    print(f"batches={len(res['batches'])} minute-windows written={res['windows_written']}")


def cmd_replay(a, s: Settings) -> None:
    eng = _engine(s)
    done_f = JsonState(s.state / "replay_done.json")
    done = set(done_f.load().get("files", []))
    for f in sorted(s.landing.glob("*.jsonl")):
        if f.name in done:
            continue
        lines = [ln for ln in f.read_text().splitlines() if ln != ""]
        st = eng.process_batch(pd.DataFrame({"payload": lines}), f"replay:{f.name}", source="files")
        done.add(f.name)
        done_f.save({"files": sorted(done)})
        print(f"{f.name}: in={st.rows_in} valid={st.rows_valid} failed={st.rows_failed} dup={st.rows_duplicate} late={st.rows_late}")


def cmd_dlq(a, s: Settings) -> None:
    eng = _engine(s)
    if a.dlq_cmd == "summary":
        _print_df(D.summary(eng))
    elif a.dlq_cmd == "list":
        df = D.load(eng, tuple(a.status.split(",")) if a.status else None)
        _print_df(df[["dlq_id", "status", "error_class", "reasons", "attempts", "transaction_id"]], a.limit)
    elif a.dlq_cmd == "retry":
        st = D.retry(eng, include_permanent=a.include_permanent, reasons=a.reasons, limit=a.limit)
        print("nothing to retry" if st is None else f"retried {st.rows_in}: resolved {st.rows_valid + st.rows_duplicate}, still failing {st.rows_failed}")
    elif a.dlq_cmd == "discard":
        print(f"discarded {D.discard(eng, a.ids or None, a.reasons, a.note)} events")
    elif a.dlq_cmd == "export":
        print(f"exported {D.export(eng, Path(a.out))} open failed events to {a.out}")


def cmd_health(a, s: Settings) -> None:
    checks = H.run_checks(Engine(s).store, s, expect_running=a.expect_running)
    for c in checks:
        print(f"{c.status:8} {c.name:15} {c.value:24} {c.detail}")
    o = H.overall(checks)
    print(f"overall: {o}")
    sys.exit({"OK": 0, "WARN": 1, "CRITICAL": 2}[o])


def cmd_dashboard(a, s: Settings) -> None:
    out = Path(a.out or s.exports / "dashboard.html")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(DASH.render_html(Engine(s).store, s, a.expect_running))
    print(f"wrote {out}")


def cmd_serve(a, s: Settings) -> None:
    srv = DASH.serve(Engine(s).store, s, a.host, a.port, expect_running=not a.no_expect_running)
    print(f"dashboard http://{a.host}:{a.port}/   health http://{a.host}:{a.port}/api/health")
    srv.serve_forever()


def cmd_reconcile(a, s: Settings) -> None:
    r = do_reconcile(Engine(s))
    print(json.dumps(r, indent=2))
    sys.exit(0 if r["unexplained_differences"] == 0 else 1)


def cmd_sync(a, s: Settings) -> None:
    print(json.dumps(Warehouse.from_url(s.warehouse_url).sync_all(Engine(s).store), indent=2))


def cmd_sql(a, s: Settings) -> None:
    for name, df in Warehouse.from_url(s.warehouse_url).run_sql_file(Path(a.file or ROOT / "sql" / "monitoring.sql")):
        print(f"\n== {name}")
        _print_df(df, 25)


def cmd_status(a, s: Settings) -> None:
    eng = Engine(s)
    print(json.dumps({sp.full_name: eng.store.count(sp) for sp in T.ALL_TABLES.values()}, indent=2))


def cmd_demo(a, s: Settings) -> None:
    """Self-contained walkthrough: produce -> Spark stream -> health -> failed events -> reference fix -> retry -> reconcile."""
    import shutil
    if s.data_dir.exists() and a.fresh:
        shutil.rmtree(s.data_dir)
    ns = argparse.Namespace
    print("1. account master (some accounts withheld on purpose)")
    cmd_init_ref(ns(accounts=a.accounts, seed=a.seed, withheld_share=0.05), s)
    print(f"\n2. produce {a.events} synthetic events with injected faults (file landing dir; Kafka needs a broker)")
    cmd_produce(ns(count=a.events, realtime=False, rate=0.0, duration=0, step_ms=20.0, seed=a.seed, fault_scale=1.0,
                   sink="file", batch_size=a.batch_size), s)
    print("\n3. PySpark Structured Streaming (availableNow: drains the landing dir, one file per micro-batch)")
    cmd_stream(ns(source="files", continuous=False, interval=10, no_windows=False), s)
    print("\n4. health + failed-event store")
    for c in H.run_checks(Engine(s).store, s):
        print(f"   {c.status:8} {c.name:15} {c.value}")
    cmd_dlq(ns(dlq_cmd="summary"), s)
    print("\n5. the account master catches up -> retry the RETRYABLE failures")
    cmd_refdata(ns(file=str(s.ref_dir / "accounts_late.csv")), s)
    cmd_dlq(ns(dlq_cmd="retry", include_permanent=False, reasons=None, limit=None), s)
    print("\n6. discard confirmed-garbage permanent failures with a note, then show what is left")
    print(f"   discarded {D.discard(_engine(s), reasons='malformed_json', note='demo: confirmed junk')} malformed_json events")
    cmd_dlq(ns(dlq_cmd="summary"), s)
    print("\n7. batch recompute from raw vs streaming tables")
    r = do_reconcile(Engine(s))
    print("  ", {k: r[k] for k in ("raw_events", "batch_valid_ids", "stream_valid_ids", "unexplained_differences", "agree")})
    print("\n8. injected (ground truth) vs observed")
    exp = json.loads((s.sim_dir / "expected_counts.json").read_text())
    eng = Engine(s)
    v, f = eng.store.read(T.VALIDATED, ["transaction_id"]), eng.store.read(T.FAILED, ["reasons", "status"])
    m = eng.store.read(T.BATCH_METRICS)
    ordinary = m[~m["is_retry"].astype(bool)]
    exp_valid = sum(exp.get(k, 0) for k in ("valid", "valid_v2", "valid_late", "unknown_account"))
    print(f"   injected valid (incl. unknown_account, valid once the master is fixed): {exp_valid}; validated now: {len(v)}")
    print(f"   injected duplicates: {exp.get('duplicate', 0)}; observed: {int(ordinary['rows_duplicate'].sum())}")
    for k in sorted(k for k in exp if k not in ("valid", "valid_v2", "valid_late", "duplicate", "unknown_account")):
        print(f"   {k:28} injected {exp[k]:5}  failed-store {int((f['reasons'] == k).sum()):5}")
    DASH_OUT = s.exports / "dashboard.html"
    DASH_OUT.parent.mkdir(parents=True, exist_ok=True)
    DASH_OUT.write_text(DASH.render_html(eng.store, s))
    print(f"\n9. dashboard written: {DASH_OUT}")


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser(prog="rtp", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--data-dir", default=None)
    sub = p.add_subparsers(dest="cmd", required=True)

    x = sub.add_parser("init-ref"); x.add_argument("--accounts", type=int, default=2000); x.add_argument("--seed", type=int, default=42)
    x.add_argument("--withheld-share", type=float, default=0.05); x.set_defaults(fn=cmd_init_ref)
    sub.add_parser("topics").set_defaults(fn=cmd_topics)
    x = sub.add_parser("refdata"); x.add_argument("action", choices=["load"]); x.add_argument("file"); x.set_defaults(fn=cmd_refdata)
    x = sub.add_parser("produce"); x.add_argument("--count", type=int, default=5000); x.add_argument("--sink", choices=["file", "kafka"], default="file")
    x.add_argument("--rate", type=float, default=0.0, help="events/second pacing (0 = unpaced)"); x.add_argument("--realtime", action="store_true",
                   help="timestamp events with the wall clock (use with --rate); default is a simulated clock ending now")
    x.add_argument("--duration", type=float, default=0.0); x.add_argument("--step-ms", type=float, default=20.0, dest="step_ms")
    x.add_argument("--batch-size", type=int, default=1000); x.add_argument("--seed", type=int, default=42)
    x.add_argument("--fault-scale", type=float, default=1.0); x.set_defaults(fn=cmd_produce)
    x = sub.add_parser("stream"); x.add_argument("--source", choices=["files", "kafka"], default="files")
    x.add_argument("--continuous", action="store_true"); x.add_argument("--interval", type=int, default=10)
    x.add_argument("--no-windows", action="store_true"); x.set_defaults(fn=cmd_stream)
    x = sub.add_parser("replay"); x.set_defaults(fn=cmd_replay)
    x = sub.add_parser("dlq"); dsub = x.add_subparsers(dest="dlq_cmd", required=True); x.set_defaults(fn=cmd_dlq)
    dsub.add_parser("summary")
    y = dsub.add_parser("list"); y.add_argument("--status"); y.add_argument("--limit", type=int, default=30)
    y = dsub.add_parser("retry"); y.add_argument("--include-permanent", action="store_true"); y.add_argument("--reasons"); y.add_argument("--limit", type=int)
    y = dsub.add_parser("discard"); y.add_argument("--ids", nargs="*"); y.add_argument("--reasons"); y.add_argument("--note", default="discarded by operator")
    y = dsub.add_parser("export"); y.add_argument("--out", default="data/exports/open_failed_events.jsonl")
    x = sub.add_parser("health"); x.add_argument("--expect-running", action="store_true"); x.set_defaults(fn=cmd_health)
    x = sub.add_parser("dashboard"); x.add_argument("--out"); x.add_argument("--expect-running", action="store_true"); x.set_defaults(fn=cmd_dashboard)
    x = sub.add_parser("serve"); x.add_argument("--host", default="127.0.0.1"); x.add_argument("--port", type=int, default=8050)
    x.add_argument("--no-expect-running", action="store_true"); x.set_defaults(fn=cmd_serve)
    sub.add_parser("reconcile").set_defaults(fn=cmd_reconcile)
    sub.add_parser("sync").set_defaults(fn=cmd_sync)
    x = sub.add_parser("sql"); x.add_argument("--file"); x.set_defaults(fn=cmd_sql)
    sub.add_parser("status").set_defaults(fn=cmd_status)
    x = sub.add_parser("demo"); x.add_argument("--events", type=int, default=6000); x.add_argument("--accounts", type=int, default=2000)
    x.add_argument("--batch-size", type=int, default=1500, dest="batch_size"); x.add_argument("--seed", type=int, default=42)
    x.add_argument("--fresh", action="store_true"); x.set_defaults(fn=cmd_demo)

    a = p.parse_args(argv)
    s = Settings(data_dir=Path(a.data_dir)) if a.data_dir else Settings()
    a.fn(a, s)


if __name__ == "__main__":
    main()
