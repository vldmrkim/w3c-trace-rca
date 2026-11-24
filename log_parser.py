"""
log_parser.py - Stage 1: template mining.

Uses the real Drain algorithm (He et al., ICWS 2017) through the `drain3`
library. If drain3 is not installed, a clearly named regex fallback is used
and a warning is printed: the fallback is NOT Drain and has no similarity
matching, so install drain3 for any reported experiment.
"""

import re
import warnings
from typing import Tuple

try:
    from drain3 import TemplateMiner
    from drain3.template_miner_config import TemplateMinerConfig
    HAVE_DRAIN3 = True
except ImportError:  # pragma: no cover
    HAVE_DRAIN3 = False


class Drain3Parser:
    """Online log parser: message -> (cluster_id, template)."""

    def __init__(self, sim_th: float = 0.4, depth: int = 4):
        cfg = TemplateMinerConfig()
        cfg.profiling_enabled = False
        cfg.drain_sim_th = sim_th
        cfg.drain_depth = depth
        self._miner = TemplateMiner(config=cfg)

    def parse(self, message: str) -> Tuple[int, str]:
        result = self._miner.add_log_message(message)
        return result["cluster_id"], result["template_mined"]


class RegexTemplateParser:
    """Fallback only: masks numbers/hex/IPs and uses exact template match."""

    _MASKS = [
        (re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b"), "<*>"),
        (re.compile(r"0x[0-9a-fA-F]+"), "<*>"),
        (re.compile(r"\b\d+(?:ms|s|us|ns|KB|MB|GB)?\b"), "<*>"),
    ]

    def __init__(self):
        self._ids = {}

    def parse(self, message: str) -> Tuple[int, str]:
        masked = message
        for rx, rep in self._MASKS:
            masked = rx.sub(rep, masked)
        return self._ids.setdefault(masked, len(self._ids) + 1), masked


def make_parser():
    if HAVE_DRAIN3:
        return Drain3Parser()
    warnings.warn("drain3 is not installed: using the regex fallback, which is not Drain.", stacklevel=2)
    return RegexTemplateParser()
