"""Worker entrypoint for DraconExec subprocess isolation.

Reads a `DraconExec` preamble, resolves it (constructed instance for the eager
form, composed-from-recipe for the lazy form), and calls `.run()`. The
preamble is the same `DraconExec` model the launcher uses -- one wire format,
one resolution path.
"""

from __future__ import annotations

import sys

from dracon import DraconLoader

from .executables import DraconExec


def main(argv: list[str]) -> int:
    if len(argv) < 2:
        print("usage: python -m broodmon._run_program <preamble.{yaml,pkl}>", file=sys.stderr)
        return 2
    preamble = argv[1]
    if preamble.endswith(".pkl"):  # deferred form (see _lower_dracon_subprocess)
        import pickle

        with open(preamble, "rb") as fh:
            spec = pickle.load(fh)
    else:
        loader = DraconLoader(capture_globals=True, context={"DraconExec": DraconExec})
        spec = loader.load(preamble)
    if not isinstance(spec, DraconExec):
        print(f"preamble did not load as DraconExec, got {type(spec).__name__}", file=sys.stderr)
        return 2
    program = spec.resolve()
    DraconExec.inject_program_context(program)
    program.run()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
