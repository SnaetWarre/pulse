import time

import harness
from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of, CaseFailure,
                     resp, raw_bulk)

FAMILY = "replication"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def _pair_cmd(ct, cr, args, history):
    line = "main " + " ".join(harness._display_arg(a) for a in args)
    history.append(line)
    req = resp(*args)
    ct.send_raw(req)
    cr.send_raw(req)
    rt = ct.read_reply(timeout=2.0)
    rr = cr.read_reply(timeout=2.0)
    if rt != rr:
        raise CaseFailure(
            f"differential mismatch at '{line}'", history=history,
            target_reply=rt, reference_reply=rr,
            diff=harness.first_diff(rt, rr))
    return rt, rr


def _replication_custom(worker):
    history = []
    procs = []
    try:
        # Primary/replica pair for target and for reference.
        def primary_args(cfg):
            if cfg.get("kind", "redis") == "redis":
                return ["--repl-diskless-sync-delay", "0"]
            return None

        ct_primary = worker.start_extra(
            "target", kind=worker.target_cfg.get("kind"),
            binary=worker.target_cfg["binary"],
            extra_args=primary_args(worker.target_cfg))
        procs.append(ct_primary)
        cr_primary = worker.start_extra(
            "reference", kind=worker.ref_cfg.get("kind"),
            binary=worker.ref_cfg["binary"],
            extra_args=primary_args(worker.ref_cfg))
        procs.append(cr_primary)
        ct_replica = worker.start_extra(
            "target", kind=worker.target_cfg.get("kind"),
            binary=worker.target_cfg["binary"])
        procs.append(ct_replica)
        cr_replica = worker.start_extra(
            "reference", kind=worker.ref_cfg.get("kind"),
            binary=worker.ref_cfg["binary"])
        procs.append(cr_replica)

        tp = harness.open_client(ct_primary.host, ct_primary.port)
        rp = harness.open_client(cr_primary.host, cr_primary.port)
        tr = harness.open_client(ct_replica.host, ct_replica.port)
        rr = harness.open_client(cr_replica.host, cr_replica.port)
        try:
            _pair_cmd(tp, rp, ("SET", "pre", "value"), history)
            # Configure replicas pointing at their respective primaries.
            args = ("REPLICAOF", "127.0.0.1", str(ct_primary.port))
            history.append("main REPLICAOF 127.0.0.1 <target-primary-port>")
            tr.send_raw(resp(*args))
            rr.send_raw(resp("REPLICAOF", "127.0.0.1", str(cr_primary.port)))
            rt = tr.read_reply(timeout=2.0)
            rr_raw = rr.read_reply(timeout=2.0)
            if rt != rr_raw:
                raise CaseFailure(
                    "differential mismatch at replica REPLICAOF", history=history,
                    target_reply=rt, reference_reply=rr_raw,
                    diff=harness.first_diff(rt, rr_raw))
            # Wait until the initial key has replicated to both replicas.  A
            # replica answers PING before its initial sync finishes, so poll
            # the actual replicated value instead.
            def wait_for_value(key, want, label):
                last_t = last_r = None
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    if len(history) > 30:
                        del history[2:len(history) - 20]
                    history.append(f"main GET {key}")
                    tr.send_raw(resp("GET", key))
                    rr.send_raw(resp("GET", key))
                    last_t = tr.read_reply(timeout=2.0)
                    last_r = rr.read_reply(timeout=2.0)
                    if last_t.startswith(b"-") or last_r.startswith(b"-"):
                        raise CaseFailure(
                            f"differential mismatch at replica GET {key}",
                            history=history, target_reply=last_t,
                            reference_reply=last_r,
                            diff=harness.first_diff(last_t, last_r))
                    if last_t == raw_bulk(want) and last_r == raw_bulk(want):
                        return
                    for side, reply in (("target", last_t), ("reference", last_r)):
                        if reply not in (b"$-1\r\n", raw_bulk(want)):
                            raise CaseFailure(
                                f"unexpected replica GET {key} reply on {side}",
                                history=history, target_reply=last_t,
                                reference_reply=last_r,
                                diff=harness.first_diff(last_t, last_r))
                    time.sleep(0.03)
                raise CaseFailure(
                    f"replication did not deliver {label} before timeout",
                    history=history, target_reply=last_t,
                    reference_reply=last_r,
                    diff=harness.first_diff(last_t or b"", last_r or b""))

            wait_for_value("pre", "value", "initial sync")
            _pair_cmd(tp, rp, ("SET", "repl", "hello"), history)
            wait_for_value("repl", "hello", "write")
            # Check replica role reply shape/content parity.
            history.append("main ROLE")
            tr.send_raw(resp("ROLE"))
            rr.send_raw(resp("ROLE"))
            rt = tr.read_reply(timeout=2.0)
            rr_raw = rr.read_reply(timeout=2.0)
            # Replica master host/port in ROLE differ between the two pairs,
            # so compare only the top-level role word and shape.
            ok, detail = harness.compare_replies(
                rt, rr_raw, shape("ROLE on a replica embeds its primary address"))
            if not ok:
                raise CaseFailure(
                    "differential mismatch at replica ROLE", history=history,
                    target_reply=rt, reference_reply=rr_raw, diff=detail,
                    comparator="shape")
        finally:
            for c in (tp, rp, tr, rr):
                c.close()
    finally:
        for p in procs:
            try:
                p.stop(timeout=1.5)
            except Exception:
                pass


def build():
    cases = []

    cases.append(C("role-wait", "role", [
        cmd("ROLE"),
        cmd("ROLE", "extra"),
        cmd("WAIT", "0", "0"),
        cmd("WAIT", "0", "1000"),
        cmd("WAIT", "1", "10"),
        cmd("WAIT", "2", "10"),
        cmd("WAIT", "-1", "0"),
        cmd("WAIT", "0", "-1"),
        cmd("WAIT", "abc", "0"),
        cmd("WAIT", "0"),
        cmd("WAIT"),
        cmd("WAITAOF", "0", "0", "0"),
        cmd("WAITAOF", "1", "0", "0"),
        cmd("WAITAOF", "0", "1", "10"),
        cmd("WAITAOF", "1", "1", "10"),
        cmd("WAITAOF", "0", "0", "abc"),
        cmd("WAITAOF", "0", "0"),
        cmd("WAITAOF"),
    ]))

    cases.append(C("replicaof-replconf", "replicaof", [
        cmd("REPLICAOF", "NO", "ONE"),
        cmd("SLAVEOF", "NO", "ONE"),
        cmd("REPLICAOF", "NO"),
        cmd("REPLICAOF"),
        cmd("REPLICAOF", "NO", "ONE", "extra"),
        cmd("REPLICAOF", "127.0.0.1", "notaport"),
        cmd("SLAVEOF", "NO"),
        cmd("SLAVEOF"),
        cmd("REPLCONF", "listening-port", "12345"),
        cmd("REPLCONF", "capa", "eof", "capa", "psync2"),
        cmd("REPLCONF", "BOGUS", "x"),
        cmd("REPLCONF"),
        cmd("ROLE"),
        cmd("FAILOVER"),
        cmd("FAILOVER", "BOGUS"),
        cmd("FAILOVER", "ABORT", "extra"),
    ]))

    cases.append(C("psync-sync", "psync", [
        connect("rep"),
        send("PSYNC", "?", "-1", conn="rep"),
        read("rep", cmp=shape("PSYNC FULLRESYNC contains a random replication id")),
        close("rep"),
        cmd("PSYNC"),
        cmd("PSYNC", "?"),
        cmd("PSYNC", "?", "abc"),
        cmd("SYNC", "extra"),
        cmd("SYNC", "a", "b"),
    ]))

    cases.append(C("replication-pair", "replicaof", [], custom=_replication_custom))

    return cases
