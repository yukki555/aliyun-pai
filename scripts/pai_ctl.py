#!/usr/bin/env python3
"""Standalone Aliyun PAI operator entrypoint."""

import sys

sys.dont_write_bytecode = True

from pai_lib.cli import main

if __name__ == "__main__":
    sys.exit(main())
