#!/usr/bin/env python3
"""Starts two headless daemons and checks their IPC snapshots.

Run from the repository root after `cargo build -p xtransd`.
"""

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

BIN = Path("target/debug/xtransd").resolve()
RELAY_BIN = Path("target/debug/xtrans-relay").resolve()


class Daemon:
    def __init__(self, root: Path, extra_args: list[str] | None = None):
        self.dir = root
        self.dir.mkdir(parents=True, exist_ok=True)
        self.socket = root.with_suffix(".sock")
        self.log = open(root.with_suffix(".log"), "a")
        self.counter = 0
        self.process = None
        self.extra_args = extra_args or []
        self.start()

    def start(self):
        if self.socket.exists():
            self.socket.unlink()
        env = dict(os.environ, XTRANS_SOCKET=str(self.socket), RUST_LOG="debug")
        self.process = subprocess.Popen(
            [str(BIN), "--config", str(self.dir), "--headless", *self.extra_args],
            env=env,
            stdout=self.log,
            stderr=subprocess.STDOUT,
        )
        for _ in range(50):
            try:
                self.call("get_state")
                return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError(f"daemon at {self.dir} did not start")

    def kill(self):
        self.process.kill()
        self.process.wait(timeout=5)

    def call(self, method: str, **params):
        self.counter += 1
        request = {"v": 1, "id": self.counter, "method": method, "params": params}
        with socket.socket(socket.AF_UNIX) as client:
            client.settimeout(5.0)
            client.connect(str(self.socket))
            client.sendall(json.dumps(request).encode() + b"\n")
            data = b""
            while not data.endswith(b"\n"):
                chunk = client.recv(65536)
                if not chunk:
                    break
                data += chunk
        response = json.loads(data)
        if "error" in response:
            raise RuntimeError(f"{method}: {response['error']}")
        return response["result"]

    def stop(self):
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
        self.log.close()


def wait_for(daemon: Daemon, check, what: str, timeout: float = 5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state = daemon.call("get_state")
        result = check(state)
        if result:
            return state, result
        time.sleep(0.1)
    raise AssertionError(f"timed out waiting for {what}")


def wait_for_port(log: Path) -> int:
    """Reads the relay's listening port from its log line."""
    import re
    for _ in range(50):
        if log.exists():
            match = re.search(r"127\.0\.0\.1:(\d+)", log.read_text())
            if match:
                return int(match.group(1))
        time.sleep(0.1)
    raise AssertionError(f"relay did not report its port in {log}")


def main() -> int:
    keep = os.environ.get("KEEP_TMP")
    tmp_ctx = tempfile.TemporaryDirectory() if not keep else None
    tmp = tmp_ctx.name if tmp_ctx else keep
    root = Path(tmp)
    root.mkdir(parents=True, exist_ok=True)
    a = None
    b = None
    relay = None
    relay_log = None
    try:
        a = Daemon(root / "a")
        b = Daemon(root / "b")
        state = a.call("get_state")
        assert state["daemon_running"], "daemon reports not running"
        assert state["device_id"].startswith("XT-"), state["device_id"]
        assert state["pending_transfer"] is None
        other = b.call("get_state")
        assert other["device_id"] != state["device_id"], "both daemons share an identity"
        print(f"A={state['device_id']} B={other['device_id']}")

        # Pair A -> B: both sides must see the same SAS, then trust each other.
        listen_b = wait_for(b, lambda s: s["listen"], "B listen addresses")[1][-1]
        a.call("pair", address=listen_b)
        req_a = wait_for(a, lambda s: s["pairing"], "A pairing request")[1]
        req_b = wait_for(b, lambda s: s["pairing"], "B pairing request")[1]
        assert req_a["sas"] == req_b["sas"], f"SAS mismatch: {req_a['sas']} != {req_b['sas']}"
        print(f"SAS={req_a['sas']} matched; A sees {req_a['peer_name']}, B sees {req_b['peer_name']}")
        b.call("pair_decision", peer_id=req_b["peer_id"], accept=True)
        a.call("pair_decision", peer_id=req_a["peer_id"], accept=True)
        online_a = wait_for(a, lambda s: [p["id"] for p in s["peers"] if p["online"]], "A sees B online")[1]
        online_b = wait_for(b, lambda s: [p["id"] for p in s["peers"] if p["online"]], "B sees A online")[1]
        assert online_a == [req_a["peer_id"]], online_a
        assert online_b == [req_b["peer_id"]], online_b
        print(f"paired: A trusts {online_a}, B trusts {online_b}")

        # Clipboard sync A -> B: A sends, B must apply it.
        a_text = "hello from A " + state["device_id"]
        a.call("send_clipboard", text=a_text)
        got_b = wait_for(b, lambda s: [h["preview"] for h in s["history"] if h["preview"] == a_text], "B clipboard history")[1]
        print("B received clipboard:", got_b)

        # Content above the inline limit follows as a transfer carrying the item id.
        large_text = "large clipboard " + state["device_id"] + " " + "x" * 5000
        a.call("send_clipboard", text=large_text)
        got_b = wait_for(b, lambda s: [h["preview"] for h in s["history"] if h["preview"] == large_text[:120]], "B large clipboard", timeout=30.0)[1]
        print("B received clipboard through a transfer:", got_b[0][:40], "...")

        # File transfer A -> B with auto-accept on B.
        sample = root / "sample.bin"
        sample.write_bytes(bytes(range(256)) * 4096 + b"tail")
        b.call("update_settings", auto_accept=True, receive_dir=str(root / "b" / "inbox"))
        a.call("send_files", peer_id=req_a["peer_id"], paths=[str(sample)])
        try:
            done = wait_for(a, lambda s: [t["id"] for t in s["transfers"] if t["state"] == "sent"], "A transfer sent", timeout=8.0)[1]
        except AssertionError:
            sb = b.call("get_state")
            print("B transfers:", sb["transfers"], "pending:", sb["pending_transfer"], "auto_accept:", sb["auto_accept"], "receive_dir:", sb["receive_dir"])
            print("A transfers:", a.call("get_state")["transfers"])
            raise
        got = wait_for(b, lambda s: [(t["id"], t["path"]) for t in s["transfers"] if t["state"] == "done"], "B transfer done")[1]
        received = Path(got[0][1])
        assert received.exists(), received
        assert received.read_bytes() == sample.read_bytes(), "file content differs"
        print(f"file transfer OK: {received.name} {received.stat().st_size} bytes")

        # Decline path (what the tray's "Decline file" button sends): B asks first,
        # declines, and both sides must record the transfer as declined with no pending entry left.
        b.call("update_settings", auto_accept=False)
        declined_src = root / "declined.bin"
        declined_src.write_bytes(b"not wanted")
        a.call("send_files", peer_id=req_a["peer_id"], paths=[str(declined_src)])
        pend = wait_for(b, lambda s: s["pending_transfer"], "B pending decision")[1]
        assert pend["name"] == "declined.bin", pend
        b.call("transfer_decision", transfer_id=pend["tid"], accept=False)
        declined_a = wait_for(a, lambda s: [t["state"] for t in s["transfers"] if t["id"] == pend["tid"]] == ["declined"], "A sees decline")[1]
        declined_b = wait_for(b, lambda s: ([t["state"] for t in s["transfers"] if t["id"] == pend["tid"]] == ["declined"] and s["pending_transfer"] is None), "B sees decline")[1]
        assert declined_b, declined_b
        print("declined transfer OK: both sides report declined, no pending entry")
        b.call("update_settings", auto_accept=True)

        # Interrupted transfer: kill B mid-receive, restart it, reconnect, and the
        # sender must re-offer with the same tid so the receiver resumes from .part.
        big = root / "big.bin"
        big.write_bytes(os.urandom(48 * 1024 * 1024))
        a.call("send_files", peer_id=req_a["peer_id"], paths=[str(big)])
        partial = wait_for(b, lambda s: [t for t in s["transfers"] if t["name"] == "big.bin" and 0 < t["bytes_done"] < t["size"]], "B partial receive", timeout=10.0)[1][0]
        inbox = root / "b" / "inbox"
        candidates = list(inbox.glob(".xtrans-*/data.part"))
        assert candidates, f"no .part file in {inbox}: {list(inbox.iterdir())}"
        b.kill()
        # QUIC idle timeout on the sender is 30 s, so the loss is detected within that bound.
        wait_for(a, lambda s: not [p for p in s["peers"] if p["online"]], "A sees B offline", timeout=45.0)
        b.start()
        listen_a = a.call("get_state")["listen"][-1]
        b.call("connect", address=listen_a, peer_id=req_b["peer_id"])
        tid = partial["id"]
        resumed = wait_for(a, lambda s: [t for t in s["transfers"] if t["id"] == tid and t["state"] == "sent"], "A resumed transfer sent", timeout=30.0)[1]
        got_b = wait_for(b, lambda s: [(t["id"], t["path"]) for t in s["transfers"] if t["id"] == tid and t["state"] == "done"], "B resumed transfer done", timeout=30.0)[1]
        final = Path(got_b[0][1])
        assert final.read_bytes() == big.read_bytes(), "resumed file content differs"
        print(f"interrupted transfer resumed OK: {final.name} {final.stat().st_size} bytes")

        # Relay fallback: B comes back on a different port without mDNS, so A cannot reach it on
        # LAN. Both daemons point at a local relay; A sends to the offline trusted peer.
        relay_dir = root / "relay"
        relay_dir.mkdir()
        relay_log = open(root / "relay.log", "a")
        relay = subprocess.Popen(
            [str(RELAY_BIN), "--listen", "127.0.0.1:0", "--data-dir", str(relay_dir), "--auth-required", "false"],
            env=dict(os.environ, RUST_LOG="info"),
            stdout=relay_log, stderr=subprocess.STDOUT,
        )
        try:
            relay_port = wait_for_port(root / "relay.log")
            relay_url = f"http://127.0.0.1:{relay_port}"
            a.call("update_settings", relay_url=relay_url)
            b.call("update_settings", relay_url=relay_url)
            b.stop()
            b.log = open(b.dir.with_suffix(".log"), "a")
            # Without LAN discovery B is reachable only through the relay, so the lock
            # checks below exercise a real fallback.
            b.extra_args = ["--relay", relay_url, "--no-lan"]
            b.start()
            # The relay session stays up while B is down (store-and-forward); only the LAN
            # link has to disappear.
            wait_for(a, lambda s: not [p for p in s["peers"] if p["online"] and "lan" in (p["transport"] or "")], "A sees B offline on LAN", timeout=45.0)
            relay_text = "relayed clipboard " + state["device_id"]
            a.call("send_clipboard", text=relay_text, peer_id=req_a["peer_id"])
            got_b = wait_for(b, lambda s: [h["preview"] for h in s["history"] if h["preview"] == relay_text], "B relayed clipboard", timeout=30.0)[1]
            print("relay fallback delivered clipboard:", got_b)

            # Transport lock: with LAN locked, A must refuse to use the relay even though B
            # is reachable only through it; no silent fallback.
            a.call("update_settings", transport_lock="lan")
            wait_for(a, lambda s: s["transport_lock"] == "lan", "A lock applied")
            locked_text = "locked clipboard " + state["device_id"]
            a.call("send_clipboard", text=locked_text, peer_id=req_a["peer_id"])
            rejected = wait_for(a, lambda s: s["diagnostics"] if "Could not send" in s["diagnostics"] else None, "A reports the rejected send", timeout=10.0)[1]
            time.sleep(2.0)
            assert not [h for h in b.call("get_state")["history"] if h["preview"] == locked_text], "locked send leaked through the relay"
            print("transport lock honored:", rejected.strip())
            # "direct" keeps only local links: with B reachable through the relay alone the send is refused.
            a.call("update_settings", transport_lock="direct")
            wait_for(a, lambda s: s["transport_lock"] == "direct", "A direct lock applied")
            direct_text = "direct clipboard " + state["device_id"]
            a.call("send_clipboard", text=direct_text, peer_id=req_a["peer_id"])
            wait_for(a, lambda s: s["diagnostics"] if "Could not send" in s["diagnostics"] else None, "A reports the direct-only rejection", timeout=10.0)
            time.sleep(2.0)
            assert not [h for h in b.call("get_state")["history"] if h["preview"] == direct_text], "direct-only send leaked through the relay"
            print("direct lock honored")
            a.call("update_settings", transport_lock="auto")
            wait_for(a, lambda s: s["transport_lock"] == "auto", "A lock released")
            # Back on automatic routing the relay is used again.
            auto_text = "automatic clipboard " + state["device_id"]
            a.call("send_clipboard", text=auto_text, peer_id=req_a["peer_id"])
            wait_for(b, lambda s: [h["preview"] for h in s["history"] if h["preview"] == auto_text], "B automatic clipboard", timeout=30.0)
            print("automatic routing resumed through the relay")

            # Rendezvous pairing: a third daemon pairs with A through the relay slot
            # alone. Both sides show the same SAS; after confirming on both ends C is trusted
            # and a clipboard item flows A -> C through the relay.
            c = Daemon(root / "c", ["--relay", relay_url])
            try:
                code = "A7K2Q9"
                a.call("pair_with_code", code=code)
                c.call("pair_with_code", code=code)
                req_a = wait_for(a, lambda s: s["pairing"], "A rendezvous pairing request", timeout=30.0)[1]
                req_c = wait_for(c, lambda s: s["pairing"], "C rendezvous pairing request", timeout=30.0)[1]
                assert req_a["sas"] == req_c["sas"], f"rendezvous SAS mismatch: {req_a['sas']} != {req_c['sas']}"
                a.call("pair_decision", peer_id=req_a["peer_id"], accept=True)
                c.call("pair_decision", peer_id=req_c["peer_id"], accept=True)
                # Trust is written on confirmation, so C appears in A's list afterwards.
                wait_for(a, lambda s: [p for p in s["peers"] if p["id"] == req_a["peer_id"] and p["trusted"]], "A trusts C", timeout=10.0)
                rendezvous_text = "rendezvous clipboard through the relay"
                a.call("send_clipboard", text=rendezvous_text, peer_id=req_a["peer_id"])
                wait_for(c, lambda s: [h["preview"] for h in s["history"] if h["preview"] == rendezvous_text], "C rendezvous clipboard", timeout=30.0)
                print("rendezvous pairing OK: SAS", req_a["sas"], "then clipboard delivered through the relay")
                # Routing decisions are persisted and exposed in the snapshot for the tray.
                decisions = a.call("get_state")["routing_decisions"]
                assert decisions and decisions[0]["chosen"] == "relay", decisions[:2]
                assert any("relay" in text for text in decisions[0]["candidates"]), decisions[0]
                print("routing decisions visible:", decisions[0]["chosen"], decisions[0]["candidates"])
            finally:
                c.stop()
        finally:
            if relay is not None and relay.poll() is None:
                relay.terminate()
                try:
                    relay.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    relay.kill()
                    relay.wait(timeout=5)
            if relay_log is not None:
                relay_log.close()
        return 0
    finally:
        if b is not None:
            b.stop()
        if a is not None:
            a.stop()
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


if __name__ == "__main__":
    sys.exit(main())
