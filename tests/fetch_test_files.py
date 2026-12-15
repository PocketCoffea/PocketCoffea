#!/usr/bin/env python3
"""Copy the NanoAOD files the tests read into a cache directory for PC_TEST_FILE_CACHE.

    python tests/fetch_test_files.py <cache dir> [--list] [--jobs N]

The URLs are collected from the files under tests/ (dataset JSONs and Python files):
every root:// URL of a NanoAOD file under /store/ (not the reference outputs of the
full-config tests, nor commented-out lines). Each file is copied with xrdcp to
``<cache dir>/store/...``, skipping the files already there; a file listed under several
hosts is tried at each in turn. Needs xrdcp and a grid proxy. See tests/file_cache.py.
"""
import argparse
import os
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

TESTS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(TESTS_DIR))
from file_cache import store_path  # noqa: E402

_URL = re.compile(r"root://[^\s\"']+?\.root")


def collect_urls(tests_dir=TESTS_DIR):
    """{store path: [urls]} for the NanoAOD files referenced under ``tests_dir``."""
    urls = {}
    for path in sorted(tests_dir.rglob("*")):
        if path.suffix not in (".json", ".py") or not path.is_file():
            continue
        # reference outputs of the full-config tests record old inputs: skip them
        if "__pycache__" in path.parts or any(part.startswith("output_") for part in path.relative_to(tests_dir).parts):
            continue
        text = path.read_text(errors="ignore")
        if path.suffix == ".py":
            # leave out commented-out files
            text = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
        for url in _URL.findall(text):
            store = store_path(url)
            # Only real NanoAOD datasets; the made-up URLs of the unit tests are left out
            if store is None or "/NANOAOD" not in store:
                continue
            urls.setdefault(store, [])
            if url not in urls[store]:
                urls[store].append(url)
    return urls


def fetch(store, urls, cache_dir):
    target = cache_dir / store
    if target.is_file():
        return f"cached    {store}"
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(f"{target.name}.part{os.getpid()}")
    for url in urls:
        result = subprocess.run(["xrdcp", "--nopbar", "--force", url, str(partial)],
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        if result.returncode == 0:
            partial.rename(target)
            return f"copied    {store} ({target.stat().st_size / 1e9:.2f} GB, from {url})"
        partial.unlink(missing_ok=True)
        last_error = result.stdout.strip().splitlines()[-1:] or ["xrdcp failed"]
    return f"FAILED    {store}: {last_error[0]}"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("cache_dir", type=Path)
    parser.add_argument("--list", action="store_true", help="print the URLs and copy nothing")
    parser.add_argument("--jobs", type=int, default=4, help="parallel copies (default 4)")
    args = parser.parse_args(argv)

    urls = collect_urls()
    if args.list:
        for store, store_urls in urls.items():
            print(store, *store_urls, sep="\n    ")
        return 0
    if not args.cache_dir.is_dir():
        parser.error(f"{args.cache_dir} is not a directory")
    with ThreadPoolExecutor(args.jobs) as pool:
        results = list(pool.map(lambda item: fetch(*item, args.cache_dir), urls.items()))
    for line in results:
        print(line)
    return 1 if any(line.startswith("FAILED") for line in results) else 0


if __name__ == "__main__":
    sys.exit(main())
