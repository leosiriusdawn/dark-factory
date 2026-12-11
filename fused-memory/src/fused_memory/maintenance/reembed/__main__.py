import sys

from shared.cli_boundary import run_cli

from fused_memory.maintenance.reembed.cli import main

if __name__ == '__main__':
    sys.exit(run_cli(main))
