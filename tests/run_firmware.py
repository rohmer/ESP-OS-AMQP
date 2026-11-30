"""Build isolated AMQP SDK contracts and optionally verify them in bundled QEMU."""
import argparse
import importlib.util
import os
from pathlib import Path
import queue
import subprocess
import sys
import threading
import time


def run():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=("esp32s3", "esp32p4"), default="esp32s3")
    parser.add_argument("--build-dir", type=Path)
    parser.add_argument("--build-only", action="store_true")
    parser.add_argument("--timeout", type=float, default=60)
    parser.add_argument("--jobs", type=int, default=4)
    args = parser.parse_args()
    if not 1 <= args.jobs <= 64 or not 0 < args.timeout <= 3600:
        parser.error("--jobs must be 1..64 and --timeout must be greater than zero and at most 3600")
    tests = Path(__file__).resolve().parent
    project = tests / "firmware"
    espos = tests.parents[2]
    suffix = ""
    build = (args.build_dir or espos / "build" / f"amqp-qa-{args.target}{suffix}").resolve()
    build.mkdir(parents=True, exist_ok=True)
    idf = Path(os.environ["IDF_PATH"]) / "tools/idf.py"
    defaults = str(project / "sdkconfig.defaults")
    command = [sys.executable, str(idf), "-C", str(project), "-B", str(build),
        f"-DIDF_TARGET={args.target}", f"-DSDKCONFIG={build / 'sdkconfig'}",
        f"-DSDKCONFIG_DEFAULTS={defaults}", "reconfigure"]
    subprocess.run(command, check=True)
    subprocess.run(["cmake", "--build", str(build), "--parallel", str(args.jobs)], check=True)
    if args.build_only:
        print(f"AMQP_BUILD_VERIFIED target={args.target} build={build}")
        return
    if args.target != "esp32s3":
        parser.error("Bundled firmware runtime verification currently supports esp32s3; use --build-only for P4")
    runner_path = espos / "tools/qemu/run.py"
    spec = importlib.util.spec_from_file_location("espos_qemu", runner_path)
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    # Treat this isolated build tree as the emulator image workspace so the
    # normal runner's containment check also permits out-of-source builds.
    flash, efuse = runner.make_flash(build, build, False)
    runtime = runner_path.parent / "windows-x64/qemu"
    qemu = runtime / "bin/qemu-system-xtensa.exe"
    if not qemu.is_file():
        raise FileNotFoundError(f"Bundled QEMU not installed: {qemu}")
    command = [str(qemu), "-L", str(runtime / "share/qemu"), "-M", "esp32s3", "-m", "32M",
        "-drive", f"file={flash},if=mtd,format=raw",
        "-drive", f"file={efuse},if=none,format=raw,id=efuse",
        "-global", "driver=nvram.esp32s3.efuse,property=drive,value=efuse",
        "-global", "driver=timer.esp32s3.timg,property=wdt_disable,value=true",
        "-nic", "none", "-display", "none", "-monitor", "none", "-serial", "stdio"]
    flags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
    process = subprocess.Popen(command, cwd=project, stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, creationflags=flags)
    received = queue.Queue()
    lines = []

    def read_output():
        for line in iter(process.stdout.readline, b""):
            received.put(line)
        received.put(None)

    reader = threading.Thread(target=read_output, daemon=True)
    reader.start()
    completed = False
    deadline = time.monotonic() + args.timeout
    try:
        while time.monotonic() < deadline:
            try:
                line = received.get(timeout=0.2)
            except queue.Empty:
                continue
            if line is None:
                break
            lines.append(line)
            if b"AMQP_FIRMWARE_DONE" in line:
                completed = True
                break
            if any(marker in line for marker in (b"AMQP_FIRMWARE_FAILED", b"assert failed", b"Guru Meditation", b"abort() was called")):
                break
    finally:
        # Only this owned child is stopped; other running emulator sessions are untouched.
        runner.stop_process(process)
        reader.join(timeout=2)
        while not received.empty():
            line = received.get_nowait()
            if line is not None:
                lines.append(line)
        process.stdout.close()
    data = b"".join(lines)
    (build / "qemu.log").write_bytes(data)
    output = data.decode("utf-8", errors="replace")
    for line in output.splitlines():
        if "AMQP_" in line:
            print(line)
    if not completed or "AMQP_PORT_GUARDS_OK" not in output:
        raise RuntimeError(output[-12000:])
    if any(marker in output for marker in ("AMQP_FIRMWARE_FAILED", "assert failed", "Guru Meditation", "abort() was called")):
        raise RuntimeError(output[-12000:])
    print(f"AMQP_QEMU_VERIFIED target={args.target} owned_process_stopped={process.poll() is not None}")


if __name__ == "__main__":
    run()
