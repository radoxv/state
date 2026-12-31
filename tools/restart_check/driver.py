"""Run the workflow recovery probe across real process kills."""

import os
from pathlib import Path
import select
import signal
import subprocess
import tempfile
import time


def crash_at(probe, phase, scratch):
    with subprocess.Popen(
        [probe, phase, scratch], stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0
    ) as child:
        try:
            # Keep stdin open so the probe stays parked at the cut until killed.
            deadline = time.monotonic() + 5
            for byte in b"READY\n":
                ready, _, _ = select.select([child.stdout], [], [], max(0, deadline - time.monotonic()))
                if not ready or child.stdout.read(1) != bytes([byte]):
                    raise RuntimeError(f"{phase}: probe did not reach the crash cut")
            child.kill()
            status = child.wait(timeout=5)
            if status != -signal.SIGKILL:
                raise RuntimeError(f"{phase}: expected SIGKILL, got {status}")
        finally:
            if child.poll() is None:
                child.kill()


def main():
    root = Path(__file__).resolve().parents[2]
    build = root / ".build" / "restart-check"
    build.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=build) as scratch:
        probe = Path(scratch) / "probe"
        subprocess.run(
            [os.environ["V"], "-W", "-gc", "none", "-cc", "gcc", "-o", probe,
             Path(__file__).with_name("probe.v").resolve()],
            cwd=root, check=True, timeout=90,
        )
        crash_at(probe, "write", scratch)
        crash_at(probe, "recover", scratch)
        subprocess.run([probe, "verify", scratch], check=True, timeout=5)
    print("restart-check: write and recovery cuts verified")


if __name__ == "__main__":
    main()
