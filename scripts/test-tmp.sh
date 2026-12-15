#!/usr/bin/env python3
"""Run COMMAND with temporary stores on a shared macOS RAM disk when available.
--hold prints the directory and holds it until stdin closes (browser workers).
--host sets only NTP_TEST_TMP, keeping SwiftPM's own temporary files on disk.
"""
from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
import plistlib
import signal
import subprocess
import sys
import tempfile

VOLUME = Path("/Volumes/NTP-Test-RAM-2")
TMP = VOLUME / "tmp"
RAM = "ram://33554432"  # 16 GiB


def disk(*args):
    return subprocess.check_output(args, stderr=subprocess.DEVNULL)


def acquire():
    if VOLUME.exists():
        # Never adopt or eject an unrelated volume with the same name.
        if not (TMP.is_dir() and not TMP.is_symlink() and TMP.stat().st_uid == os.getuid() and os.access(TMP, os.W_OK)):
            return None
        for image in plistlib.loads(disk("hdiutil", "info", "-plist"))["images"]:
            entries = image["system-entities"]
            if image.get("image-path") == RAM and any(e.get("mount-point") == str(VOLUME) for e in entries):
                return entries[0]["dev-entry"]
        return None

    device = disk("hdiutil", "attach", "-nomount", RAM).decode().split()[0]
    try:
        disk("diskutil", "eraseVolume", "APFS", VOLUME.name, device)
        VOLUME.chmod(0o700)
        TMP.mkdir(mode=0o700)
    except (OSError, subprocess.CalledProcessError):
        detach(device)
        raise
    return device


def detach(device):
    # Never force a busy disk. A later run can pick it up and retry.
    subprocess.run(["diskutil", "eject", device], stdout=subprocess.DEVNULL)


@contextmanager
def temporary():
    if sys.platform != "darwin":
        yield None
        return
    # One lock pair for every checkout, since every checkout shares the one volume.
    # Mounting and detaching are serialized; runs share the other lock for their lifetime.
    locks = Path.home() / "Library/Caches"
    with (locks / "ntp-test-volume.gate").open("a") as gate, (locks / "ntp-test-volume.lock").open("a") as lease:
        fcntl.flock(gate, fcntl.LOCK_EX)
        try:
            device = acquire()
        except (OSError, subprocess.CalledProcessError):
            device = None
        if device:
            fcntl.flock(lease, fcntl.LOCK_SH)
        fcntl.flock(gate, fcntl.LOCK_UN)
        try:
            yield str(TMP) if device else None
        finally:
            if device:
                fcntl.flock(gate, fcntl.LOCK_EX)
                try:
                    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    pass  # Other runs still need the disk.
                else:
                    detach(device)


def main(args):
    if not args:  # Older callers expect a directory without holding a lease.
        print(tempfile.gettempdir())
        return 0
    with temporary() as folder:
        if args == ["--hold"]:
            print(folder or tempfile.gettempdir(), flush=True)
            sys.stdin.read()
            return 0
        host = args[0] == "--host"
        if folder:
            os.environ["NTP_TEST_TMP" if host else "TMPDIR"] = folder
        child = subprocess.Popen(args[1:] if host else args)
        for sig in (signal.SIGTERM, signal.SIGHUP, signal.SIGINT):
            signal.signal(sig, lambda number, _: child.send_signal(number))
        return child.wait()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
