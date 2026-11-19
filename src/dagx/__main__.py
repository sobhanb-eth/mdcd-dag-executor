"""python -m dagx: the dagx command line. With no arguments it prints the
version (covered by the CLI smoke test).
"""

import sys

import dagx


def main() -> None:
    if len(sys.argv) > 1:
        from dagx.product.cli import main as cli_main

        raise SystemExit(cli_main(sys.argv[1:]))
    print(f"dagx {dagx.__version__}")
    print("usage: dagx {validate,run,timeline,cancel,serve} --help")


if __name__ == "__main__":
    main()
