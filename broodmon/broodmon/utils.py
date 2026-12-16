import re

ENV_NAME = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')

# CSI (incl. private-mode params), OSC (BEL- or ST-terminated), other 2-byte escapes
_ANSI_RE = re.compile(r'\x1b\[[0-?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|\x1b[@-_]')


def strip_ansi(text: str) -> str:
    """Remove ANSI escape sequences from text."""
    return _ANSI_RE.sub('', text)
