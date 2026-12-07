#!/usr/bin/env python3
"""Normalize copied requirements and refresh already installed security targets."""
import importlib.metadata
from pathlib import Path
import re
import sys

source, destination, constraints = map(Path, sys.argv[1:])
lines = [line for line in source.read_text().splitlines()
         if line.strip() not in {'-c requirements-security.txt', '--find-links vendor/wheels/common'}]
for line in constraints.read_text().splitlines():
    match = re.match(r'^([A-Za-z0-9][A-Za-z0-9_.-]*)', line.strip())
    if not match:
        continue
    name = match.group(1)
    try:
        importlib.metadata.distribution(name)
    except importlib.metadata.PackageNotFoundError:
        continue
    lines.append(name)
destination.write_text('\n'.join(lines) + '\n')
