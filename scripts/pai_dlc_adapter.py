#!/usr/bin/env python3
"""BatchCli Protocol v1 entrypoint for Aliyun PAI DLC."""

import sys

sys.dont_write_bytecode = True

from pai_lib.adapter import main

if __name__ == "__main__":
    sys.exit(main())
