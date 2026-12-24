"""Compare daemon RSS with and without the loopback dashboard on Linux."""
import os
from pathlib import Path
import signal
import statistics
import subprocess
import tempfile
import time


def measure(console):
    args = ["target/release/ctxbus", "start", "--foreground", "--lan", "127.0.0.1:0"]
    args += ["--bind", "127.0.0.1:0"] if console else ["--no-console"]
    with tempfile.TemporaryDirectory(dir="target") as home:
        env = dict(os.environ, CTXBUS_HOME=str(Path(home).resolve()))
        with subprocess.Popen(args, env=env, stdout=subprocess.PIPE, text=True) as proc:
            try:
                # Do not log the private console link.
                for line in proc.stdout:
                    if " listening at " in line:
                        break
                else:
                    raise RuntimeError(f"daemon startup failed ({proc.wait()})")
                time.sleep(6)
                samples = []
                for _ in range(10):
                    status = Path(f"/proc/{proc.pid}/status").read_text()
                    samples.append(int(status.split("VmRSS:")[1].split()[0]))
                    time.sleep(0.5)
                return statistics.median(samples)
            finally:
                if proc.poll() is None:
                    proc.send_signal(signal.SIGINT)
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proc.kill()


baseline = measure(False)
print("idle KiB", baseline)
web = measure(True)
print("web KiB", web, "delta KiB", web - baseline)
