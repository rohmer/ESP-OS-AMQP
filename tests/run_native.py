#!/usr/bin/env python3
"""Configure, build and run the local AMQP suite without downloading dependencies."""

from __future__ import annotations

import argparse
from pathlib import Path
import subprocess
import sys


def run(arguments: list[str]) -> None:
    print("+ " + subprocess.list2cmdline(arguments), flush=True)
    subprocess.run(arguments, check=True)


def main() -> int:
    tests = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, default=tests.parents[2] / "build/amqp-native")
    parser.add_argument("--config", choices=("Release", "Debug", "RelWithDebInfo"), default="Release")
    parser.add_argument("--generator", default="Ninja", help="CMake generator (default: Ninja)")
    parser.add_argument("--cmake", default="cmake")
    parser.add_argument("--ctest", default="ctest")
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--repeat", type=int, default=1, help="Repeat each test until failure, at most N runs")
    parser.add_argument("--sanitizers", action="store_true", help="GCC/Clang ASan and UBSan (not MSVC)")
    parser.add_argument("--tls", action="store_true", help="Build the verified OpenSSL 3 native TLS adapter")
    parser.add_argument("--pika-path", type=Path, help="Enable the independent oracle using Pika from this directory")
    args = parser.parse_args()
    if not 1 <= args.jobs <= 64 or not 1 <= args.repeat <= 1000:
        parser.error("--jobs must be 1..64 and --repeat must be 1..1000")
    build = str(args.build_dir.resolve())
    run([args.cmake, "-S", str(tests / "native"), "-B", build,
         "-G", args.generator, f"-DCMAKE_BUILD_TYPE={args.config}",
         f"-DCMAKE_TRY_COMPILE_CONFIGURATION={args.config}",
         f"-DAMQP_SANITIZERS={'ON' if args.sanitizers else 'OFF'}",
         f"-DAMQP_NATIVE_TLS={'ON' if args.tls else 'OFF'}",
         f"-DAMQP_PIKA_ORACLE={'ON' if args.pika_path else 'OFF'}",
         f"-DAMQP_PIKA_PATH={args.pika_path.resolve() if args.pika_path else ''}",
         f"-DPython3_EXECUTABLE={sys.executable}"])
    run([args.cmake, "--build", build, "--config", args.config, "--parallel", str(args.jobs)])
    run([args.ctest, "--test-dir", build, "-C", args.config, "--output-on-failure",
         "--output-junit", str(Path(build) / "results.xml"), "--no-tests=error",
         "--parallel", str(args.jobs), "--repeat", f"until-fail:{args.repeat}"])
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.returncode)
