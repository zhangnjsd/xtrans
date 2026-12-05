#!/usr/bin/env python3
"""Mid-transfer migration: a receiver keeps its download when its session is
replaced, and the new session continues from the `have` bitmap.

Two headless daemons on loopback. B receives a large file from A over LAN. While
chunks still flow, B's session is dropped by restarting B; the restarted B
reconnects, and its new session must announce `TRANSFER_ACCEPT{mode: resume,
have}` on the new link so A resumes from the first missing chunk instead of
sending everything again. The resumed bytes must be fewer than the whole file.

Run from the repository root after `cargo build -p xtransd`.
"""

from __future__ import annotations

import json
import os
import re
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from smoke_daemon import Daemon, wait_for  # noqa: E402


def main() -> int:
    keep = os.environ.get("KEEP_TMP")
    tmp_ctx = tempfile.TemporaryDirectory() if not keep else None
    root = Path(tmp_ctx.name if tmp_ctx else keep)
    root.mkdir(parents=True, exist_ok=True)
    a = Daemon(root / "a")
    b = Daemon(root / "b")
    try:
        b.call("update_settings", receive_dir=str(root / "b" / "inbox"), auto_accept=True)
        listen_b = wait_for(b, lambda s: s["listen"], "B listen addresses")[1][-1]
        a.call("pair", address=listen_b)
        req_a = wait_for(a, lambda s: s["pairing"], "A pairing request")[1]
        req_b = wait_for(b, lambda s: s["pairing"], "B pairing request")[1]
        assert req_a["sas"] == req_b["sas"], f"SAS mismatch: {req_a['sas']} != {req_b['sas']}"
        b.call("pair_decision", peer_id=req_b["peer_id"], accept=True)
        a.call("pair_decision", peer_id=req_a["peer_id"], accept=True)
        wait_for(a, lambda s: [p for p in s["peers"] if p["online"]], "A sees B online")
        wait_for(b, lambda s: [p for p in s["peers"] if p["online"]], "B sees A online")

        big = root / "big.bin"
        big.write_bytes(os.urandom(48 * 1024 * 1024))
        a.call("send_files", peer_id=req_a["peer_id"], paths=[str(big)])
        # Drop A, the sender, mid-receive. B's session then fails while its
        # receiver still sits in the shared table; the session B opens after A
        # returns must continue that receiver instead of starting a new one.
        inbox = root / "b" / "inbox"
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and not list(inbox.glob(".xtrans-*/data.part")):
            time.sleep(0.02)
        assert list(inbox.glob(".xtrans-*/data.part")), f"{inbox} never received partial data"
        a.kill()
        wait_for(b, lambda s: not [p for p in s["peers"] if p["online"]], "B sees A offline", timeout=45.0)
        a.log = open(a.dir.with_suffix(".log"), "a")
        a.start()
        listen_a = a.call("get_state")["listen"][-1]
        b.call("connect", address=listen_a, peer_id=req_b["peer_id"])
        tid = wait_for(
            b,
            lambda s: [t["id"] for t in s["transfers"] if t["name"] == "big.bin"],
            "B transfer record",
            timeout=30.0,
        )[1][0]
        done = wait_for(
            b,
            lambda s: [t["path"] for t in s["transfers"] if t["id"] == tid and t["state"] == "done"],
            "B resumed transfer done",
            timeout=60.0,
        )[1][0]
        final = Path(done)
        assert final.read_bytes() == big.read_bytes(), "resumed file content differs"
        log = b.dir.with_suffix(".log").read_text()
        assert "continuing inbound transfer on a new session" in log, "B never announced a resume on the new session"
        sender_log = a.dir.with_suffix(".log").read_text()
        resumed = re.findall(r"resuming outbound transfer[^\n]*remaining_chunks=(\d+)", sender_log)
        assert resumed, "A never logged the resumed chunk count"
        total_chunks = (big.stat().st_size + 16383) // 16384
        assert int(resumed[-1]) < total_chunks, "A resent the whole file instead of resuming"
        print(f"transfer migrated onto B's new session OK: {final.name} {final.stat().st_size} bytes")
        return 0
    finally:
        a.stop()
        b.stop()
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


if __name__ == "__main__":
    sys.exit(main())
