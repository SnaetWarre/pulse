import os
import time

import harness
from harness import (make_case, cmd, send, read, sleep_ms, connect, close,
                     silent, unordered, near, shape, member_of, CaseFailure,
                     resp, raw_bulk)

FAMILY = "persistence"


def C(cid, command, steps, **kw):
    return make_case(FAMILY, cid, command, steps, **kw)


def _pair(ct, cr, args, history):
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


def _aof_restart_custom(worker):
    history = []
    procs = []
    tdir = worker._new_dir("aof-target")
    rdir = worker._new_dir("aof-reference")
    taof = os.path.join(tdir, "appendonly.aof")
    tcfg = worker.target_cfg
    rcfg = worker.ref_cfg

    def start_target():
        if tcfg.get("kind") == "redis":
            return worker.start_extra(
                "target", kind="redis", binary=tcfg["binary"],
                appendonly=True, tmpdir=tdir)
        return worker.start_extra(
            "target", kind="pulse", binary=tcfg["binary"],
            aof=taof, tmpdir=tdir)

    def start_ref():
        return worker.start_extra(
            "reference", kind="redis", binary=rcfg["binary"],
            appendonly=True, tmpdir=rdir)

    try:
        tp = start_target()
        procs.append(tp)
        rp = start_ref()
        procs.append(rp)
        ct = harness.open_client(tp.host, tp.port)
        cr = harness.open_client(rp.host, rp.port)
        try:
            _pair(ct, cr, ("SET", "keep", "value"), history)
            _pair(ct, cr, ("SET", "expiring", "value", "PX", "100000"), history)
            _pair(ct, cr, ("LPUSH", "list", "a", "b", "c"), history)
            _pair(ct, cr, ("HSET", "hash", "f1", "v1", "f2", "v2"), history)
            _pair(ct, cr, ("DEL", "gone", "missing"), history)
        finally:
            ct.close()
            cr.close()
        # Graceful stop: both persist their log before exiting.
        tp.stop(timeout=3.0, graceful=True)
        rp.stop(timeout=3.0, graceful=True)
        procs = []
        tp2 = start_target()
        procs.append(tp2)
        rp2 = start_ref()
        procs.append(rp2)
        ct = harness.open_client(tp2.host, tp2.port)
        cr = harness.open_client(rp2.host, rp2.port)
        try:
            _pair(ct, cr, ("GET", "keep"), history)
            _pair(ct, cr, ("GET", "expiring"), history)
            history.append("main TTL expiring")
            ct.send_raw(resp("TTL", "expiring"))
            cr.send_raw(resp("TTL", "expiring"))
            rt = ct.read_reply(timeout=2.0)
            rr = cr.read_reply(timeout=2.0)
            ok, detail = harness.compare_replies(
                rt, rr,
                near(3000, "TTL after restart counts wall-clock seconds elapsed"))
            if not ok:
                raise CaseFailure(
                    "differential mismatch at 'main TTL expiring'",
                    history=history, target_reply=rt, reference_reply=rr,
                    diff=detail, comparator="near")
            history.append("main LRANGE list 0 -1")
            ct.send_raw(resp("LRANGE", "list", "0", "-1"))
            cr.send_raw(resp("LRANGE", "list", "0", "-1"))
            rt = ct.read_reply(timeout=2.0)
            rr = cr.read_reply(timeout=2.0)
            if rt != rr:
                raise CaseFailure(
                    "differential mismatch at 'main LRANGE list 0 -1'",
                    history=history, target_reply=rt, reference_reply=rr,
                    diff=harness.first_diff(rt, rr))
            history.append("main HGETALL hash")
            ct.send_raw(resp("HGETALL", "hash"))
            cr.send_raw(resp("HGETALL", "hash"))
            rt = ct.read_reply(timeout=2.0)
            rr = cr.read_reply(timeout=2.0)
            ok, detail = harness.compare_replies(
                rt, rr,
                unordered("HGETALL field order is unspecified", pairs=True))
            if not ok:
                raise CaseFailure(
                    "differential mismatch at 'main HGETALL hash'",
                    history=history, target_reply=rt, reference_reply=rr,
                    diff=detail, comparator="unordered")
        finally:
            ct.close()
            cr.close()
    finally:
        for p in procs:
            try:
                p.stop(timeout=1.5)
            except Exception:
                pass


def build():
    cases = []

    cases.append(C("save-bgsave-rewrite", "save", [
        cmd("SAVE"),
        cmd("LASTSAVE", cmp=shape("LASTSAVE is a wall-clock timestamp")),
        cmd("SAVE", "extra"),
        cmd("BGSAVE", cmp=shape(
            "BGSAVE reply depends on whether a background save is active")),
        sleep_ms(350),
        cmd("BGSAVE", "SCHEDULE", cmp=shape(
            "BGSAVE reply depends on whether a background save is active")),
        sleep_ms(350),
        cmd("BGSAVE", "BOGUS"),
        cmd("BGSAVE", "SCHEDULE", "extra"),
        cmd("BGREWRITEAOF", cmp=shape(
            "BGREWRITEAOF reply wording depends on rewrite scheduling state")),
        sleep_ms(350),
        cmd("BGREWRITEAOF", "extra"),
        cmd("LASTSAVE", cmp=shape("LASTSAVE is a wall-clock timestamp")),
    ]))

    cases.append(C("backup-lifecycle", "backup|start", [
        cmd("BACKUP", "STATUS", cmp=shape(
            "BACKUP STATUS contains server-specific paths and timing")),
        cmd("BACKUP", "LIST", cmp=shape(
            "BACKUP LIST contains this server's backup entries")),
        cmd("BACKUP", "CLEANUP"),
        cmd("BACKUP", "SEAL"),
        cmd("BACKUP", "ABORT"),
        cmd("BACKUP", "START"),
        cmd("BACKUP", "ABORT"),
        cmd("BACKUP", "STATUS", cmp=shape(
            "BACKUP STATUS contains server-specific paths and timing")),
        cmd("BACKUP", "START", "extra"),
        cmd("BACKUP", "SEAL", "extra"),
        cmd("BACKUP", "ABORT", "extra"),
        cmd("BACKUP", "CLEANUP", "extra"),
        cmd("BACKUP", "LIST", "extra"),
        cmd("BACKUP", "STATUS", "extra"),
        cmd("BACKUP", "HELP"),
        cmd("BACKUP", "BOGUS"),
        cmd("BACKUP"),
    ], cleanup=(("BACKUP", "ABORT"), ("BACKUP", "CLEANUP"))))

    cases.append(C("aof-restart", "save", [],
                   custom=_aof_restart_custom))

    return cases
