"""Verify or recover one PVFS component without modifying its originals."""

import argparse
import json
from dataclasses import asdict
from pathlib import Path

from . import PairingEvidence, RecoveryRequest, discover_databases, recover_component

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("container", type=Path)
parser.add_argument("destination", type=Path)
parser.add_argument("--database", action="append", type=Path, default=[])
parser.add_argument("--search-directory", type=Path)
parser.add_argument("--provenance", type=Path)
args = parser.parse_args()
candidates = tuple(args.database)
if args.search_directory:
    candidates += discover_databases(args.search_directory)
proof = PairingEvidence(**json.loads(args.provenance.read_text())) if args.provenance else None
result = recover_component(RecoveryRequest(args.container, args.destination, candidates, proof))
print(json.dumps(asdict(result), indent=2))
raise SystemExit(0 if result.ok else 2)
