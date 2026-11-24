"""
log_parser.py - Stage 1: template mining.

Uses the real Drain algorithm (He et al., ICWS 2017) through the `drain3`
library. If drain3 is not installed, a clearly named regex fallback is used
and a warning is printed: the fallback is NOT Drain and has no similarity
matching, so install drain3 for any reported experiment.

Log messages are untrusted input. Before mining, every message is passed
through `sanitize_message`: control characters (including ANSI escape and
CR/LF log-forging sequences) are replaced by spaces and the message is cut to
MAX_MESSAGE_CHARS. Drain keeps at most `max_clusters` templates (least recently
used are evicted), so a flood of unique messages cannot grow memory without bound.
"""

import re
import warnings
from typing import Tuple

MAX_MESSAGE_CHARS = 4096
DEFAULT_MAX_CLUSTERS = 10_000
_CONTROL_CHARS = re.compile(r"[\x00-\x08\x0a-\x1f\x7f-\x9f]")  # all C0/C1 controls except TAB


def sanitize_message(message) -> str:
    """Neutralise control characters and bound the length of an untrusted log message."""
    text = message if isinstance(message, str) else str(message)
    return _CONTROL_CHARS.sub(" ", text[:MAX_MESSAGE_CHARS])

try:
    from drain3 import TemplateMiner
    from drain3.template_miner_config import TemplateMinerConfig
    HAVE_DRAIN3 = True
except ImportError:  # pragma: no cover
    HAVE_DRAIN3 = False


class Drain3Parser:
    """Online log parser: message -> (cluster_id, template)."""

    def __init__(self, sim_th: float = 0.4, depth: int = 4, max_clusters: int = DEFAULT_MAX_CLUSTERS):
        cfg = TemplateMinerConfig()
        cfg.profiling_enabled = False
        cfg.drain_sim_th = sim_th
        cfg.drain_depth = depth
        cfg.drain_max_clusters = max_clusters
        self._miner = TemplateMiner(config=cfg)

    def parse(self, message: str) -> Tuple[int, str]:
        result = self._miner.add_log_message(sanitize_message(message))
        return result["cluster_id"], result["template_mined"]


class RegexTemplateParser:
    """Fallback only: masks numbers/hex/IPs and uses exact template match."""

    _MASKS = [
        (re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b"), "<*>"),
        (re.compile(r"0x[0-9a-fA-F]+"), "<*>"),
        (re.compile(r"\b\d+(?:ms|s|us|ns|KB|MB|GB)?\b"), "<*>"),
    ]

    def __init__(self, max_templates: int = DEFAULT_MAX_CLUSTERS):
        self._ids = {}
        self._max = max_templates

    def parse(self, message: str) -> Tuple[int, str]:
        masked = sanitize_message(message)
        for rx, rep in self._MASKS:
            masked = rx.sub(rep, masked)
        if masked not in self._ids and len(self._ids) >= self._max:
            return 0, "<overflow>"  # bounded memory: unseen templates beyond the cap share one bucket
        return self._ids.setdefault(masked, len(self._ids) + 1), masked


def make_parser():
    if HAVE_DRAIN3:
        return Drain3Parser()
    warnings.warn("drain3 is not installed: using the regex fallback, which is not Drain.", stacklevel=2)
    return RegexTemplateParser()
