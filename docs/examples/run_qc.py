"""Run the BND tutorial on a private copy of Forge with its own Unix sockets."""
import argparse
from contextlib import ExitStack
import os
from pathlib import Path
from shlex import quote
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time

examples = Path(__file__).resolve().parent
bin_dir = Path(sys.executable).parent


def run_lab(work, port):
    # Only committed code. Never copy a developer's settings or use a live endpoint.
    with subprocess.Popen(["git", "archive", "HEAD", "forge"], cwd=examples.parents[1],
                          stdout=subprocess.PIPE) as source:
        with tarfile.open(fileobj=source.stdout, mode="r|") as archive:
            archive.extractall(work, filter="data")
        if source.wait():
            raise SystemExit("Run from a Git checkout of Forge.")
    subprocess.run(["git", "apply", examples / "bnd-r99.patch"], cwd=work, check=True)
    shutil.copyfile(examples / "local.toml", work / "settings.toml")
    (work / "archive").mkdir()

    env = {"PATH": os.environ["PATH"], "HOME": str(work), "PYTHONPATH": str(work),
           "ROOT_PATH_FOR_DYNACONF": str(work), "TMPDIR": str(work)}
    options = dict(cwd=work, env=env)

    with ExitStack() as services:
        def start(command, socket):
            process = subprocess.Popen([bin_dir / command], **options)
            services.callback(process.wait)
            services.callback(process.terminate)
            for _ in range(600):
                if process.poll() is not None:
                    raise SystemExit(f"{command} exited during startup")
                if (work / socket).is_socket():
                    return
                time.sleep(0.1)
            raise SystemExit(f"Timed out waiting for {socket}")

        start("forge-archive-server", "archive.sock")
        start("forge-archive-edited-updater", "edited.sock")
        start("forge-archive-clean-updater", "clean.sock")
        subprocess.run([sys.executable, examples / "make_r99.py"], **options, check=True)
        subprocess.run([bin_dir / "forge-archive-put", "--server-socket", "archive.sock",
                        "--archive", "raw", "BND-R99_s20250601.nc"], **options, check=True)
        subprocess.run([bin_dir / "forge-archive-edited-flush", "--station", "bnd"],
                       **options, check=True)
        print("Local QC directory (run this in a second activated terminal)", flush=True)
        print(f"cd {quote(str(work))}", flush=True)
        print(f"http://127.0.0.1:{port}/station/bnd/radiation-editing"
              "?view=radiation-editing-r99&start=1748800800000&end=1748801400000", flush=True)
        subprocess.run([bin_dir / "forge-vis", "--bind", "127.0.0.1", "--port", str(port)],
                       **options, check=True)


if __name__ == "__main__":
    if sys.version_info < (3, 12):
        raise SystemExit("The QC example requires Python 3.12 or newer. See docs/install.md.")
    if not (bin_dir / "forge-vis").is_file():
        raise SystemExit("Install Forge in this Python environment first. See docs/install.md.")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8001)
    parser.add_argument("--keep", action="store_true", help="retain the directory after Ctrl+C")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="forge-qc-", delete=not args.keep) as directory:
        try:
            run_lab(Path(directory), args.port)
        except KeyboardInterrupt:
            pass
