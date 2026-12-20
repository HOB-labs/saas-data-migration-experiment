#!/usr/bin/env python3
"""Start the optional read-only Data Migration evidence inspection dashboard.

The dashboard reads persisted evidence from all four sibling experiment packages.
It is not part of the automated execution path and does not collect reviewer
approvals or other human-subject data.
"""
from __future__ import annotations

import argparse
from pathlib import Path

from data_migration_governance.portal import create_app


def main() -> None:
    parser = argparse.ArgumentParser(description="Start the shared Data Migration evidence inspection dashboard.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8088)
    args = parser.parse_args()
    create_app(Path(__file__).resolve().parent).run(host=args.host, port=args.port, debug=False)


if __name__ == "__main__":
    main()
