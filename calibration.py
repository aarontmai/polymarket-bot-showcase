"""
calibration.py — the probability calibration pipeline (2026-11-17).

WHY THIS EXISTS
---------------
The bot's raw model probability (fair_prob_up, a normal-CDF diffusion
estimate, shrunk toward 0.5 by FAIR_CALIBRATION_LAMBDA) is systematically
OVERCONFIDENT: all-time post-mortems bucketed by model fair show every
band winning 7-12 points less often than predicted (0.75-0.80 band:
pred 0.770, won 0.705; 0.90+: pred 0.938, won 0.845). Because entries,
edge, and Kelly sizing all consumed that probability, the bot over-bet
exactly where it was most wrong.

This module is the fitted calibration layer that sits between the raw
model probability and every sizing decision:

    p_raw  --isotonic/Platt-->  p_calibrated
    p_final = w * p_calibrated + (1 - w) * market_price      (shrinkage)

p_final is the ONLY probability the entry path may size from when the
pipeline is enabled (config.CALIBRATION_PIPELINE_ENABLED, default OFF —
current behavior is unchanged until the operator enables it).

DESIGN RULES
------------
* Pure standard library. The runtime bot must not grow a numpy/sklearn
  dependency; fitting happens OFFLINE (tools/fit_calibration.py) and the
  fitted model is persisted as a JSON artifact this module loads.
* The calibrator is fit on resolved trades with a TIME-BASED split —
  no shuffling, no lookahead: the artifact records the exact train
  window it was fit on, and w / band gates are derived only from data
  that precedes the out-of-sample test slice (see tools/).
* Band gating: a probability band whose out-of-sample realized edge
  (win rate - avg price paid) is <= 0 with at least MIN_BAND_SAMPLES
  samples is disabled in the artifact; bands with fewer samples stay
  enabled (insufficient evidence to gate). Refit re-evaluates.
"""

from __future__ import annotations

import json
import math
import os
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, List, Optional, Sequence, Tuple

# Probability bands used for gating and reporting. These are the operator's
# calibration-report bands, applied to the CALIBRATED probability.
DEFAULT_BANDS: Tuple[Tuple[float, float], ...] = (
    (0.75, 0.80),
    (0.80, 0.85),
    (0.85, 0.90),
    (0.90, 1.01),
)

# Minimum out-of-sample samples before a band's realized edge may gate
# it. At n=100 the standard error of a win rate near 0.75 is
# sqrt(0.75*0.25/100) ~= 4.3 pts, so an observed edge <= 0 is at least
# distinguishable from a +5pt true edge; below n=100 the noise band is
# wider than the effects we would gate on. The operator's report bands carry
# n=153..952, so 100 is the loosest defensible threshold.
MIN_BAND_SAMPLES = 100


def _clamp01(p: float) -> float:
    return min(1.0, max(0.0, p))


# ---------------------------------------------------------------------------
# Isotonic regression (PAVA) — pure python
# ---------------------------------------------------------------------------

@dataclass
class IsoBlock:
    x_lo: float
    x_hi: float
    value: float          # fitted probability on [x_lo, x_hi]
    n: int

    def to_dict(self) -> dict:
        return {"x_lo": self.x_lo, "x_hi": self.x_hi,
                "value": self.value, "n": self.n}

    @staticmethod
    def from_dict(d: dict) -> "IsoBlock":
        return IsoBlock(float(d["x_lo"]), float(d["x_hi"]),
                        float(d["value"]), int(d["n"]))


def fit_isotonic(xs: Sequence[float], ys: Sequence[float]) -> List[IsoBlock]:
    """Pool-adjacent-violators fit of a monotone step function.

    xs: raw probabilities, ys: 0/1 outcomes. Returns blocks sorted by x.
    Deterministic; ties in x are pooled by the algorithm naturally.
    """
    pairs = sorted(zip(xs, ys), key=lambda t: t[0])
    blocks: List[IsoBlock] = []
    for x, y in pairs:
        blocks.append(IsoBlock(x, x, float(y), 1))
        while (len(blocks) >= 2
               and blocks[-2].value > blocks[-1].value):
            b2 = blocks.pop()
            b1 = blocks.pop()
            n = b1.n + b2.n
            v = (b1.value * b1.n + b2.value * b2.n) / n
            blocks.append(IsoBlock(b1.x_lo, b2.x_hi, v, n))
    return blocks


def isotonic_predict(blocks: Sequence[IsoBlock], x: float) -> float:
    if not blocks:
        return _clamp01(x)
    for b in blocks:
        if x <= b.x_hi:
            return b.value
    return blocks[-1].value


# ---------------------------------------------------------------------------
# Platt scaling — logistic fit by Newton-Raphson (pure python), the
# fallback when the isotonic fit is degenerate or data is scarce.
# ---------------------------------------------------------------------------

@dataclass
class PlattParams:
    a: float
    b: float

    def predict(self, x: float) -> float:
        z = self.a * x + self.b
        if z >= 0:
            return 1.0 / (1.0 + math.exp(-z))
        e = math.exp(z)
        return e / (1.0 + e)

    def to_dict(self) -> dict:
        return {"a": self.a, "b": self.b}

    @staticmethod
    def from_dict(d: dict) -> "PlattParams":
        return PlattParams(float(d["a"]), float(d["b"]))


def fit_platt(xs: Sequence[float], ys: Sequence[float],
              iters: int = 100) -> PlattParams:
    """Fit p = sigmoid(a*x + b) by Newton-Raphson with ridge damping."""
    a, b = 1.0, 0.0
    for _ in range(iters):
        g0 = g1 = 0.0
        h00 = h01 = h11 = 0.0
        for x, y in zip(xs, ys):
            z = a * x + b
            p = 1.0 / (1.0 + math.exp(-z)) if z >= 0 else math.exp(z) / (1.0 + math.exp(z))
            w = max(p * (1.0 - p), 1e-12)
            d = p - y
            g0 += d * x
            g1 += d
            h00 += w * x * x
            h01 += w * x
            h11 += w
        # ridge for stability
        h00 += 1e-6
        h11 += 1e-6
        det = h00 * h11 - h01 * h01
        if abs(det) < 1e-14:
            break
        da = (h11 * g0 - h01 * g1) / det
        db = (h00 * g1 - h01 * g0) / det
        a -= da
        b -= db
        if max(abs(da), abs(db)) < 1e-10:
            break
    return PlattParams(a, b)


# ---------------------------------------------------------------------------
# Band gating
# ---------------------------------------------------------------------------

@dataclass
class BandGate:
    lo: float
    hi: float
    n: int
    realized_edge: Optional[float]   # win rate - avg price paid (pre-test)
    enabled: bool

    def to_dict(self) -> dict:
        return {"lo": self.lo, "hi": self.hi, "n": self.n,
                "realized_edge": self.realized_edge, "enabled": self.enabled}

    @staticmethod
    def from_dict(d: dict) -> "BandGate":
        return BandGate(float(d["lo"]), float(d["hi"]), int(d["n"]),
                        d.get("realized_edge"), bool(d["enabled"]))


def compute_band_gates(rows: Sequence[dict],
                       bands=DEFAULT_BANDS,
                       min_samples: int = MIN_BAND_SAMPLES) -> List[BandGate]:
    """rows: pre-test trades with keys p_cal, won (0/1), price (paid).

    A band is disabled iff it has >= min_samples AND realized edge <= 0.
    Bands below the sample floor stay enabled (no evidence to gate on).
    """
    gates: List[BandGate] = []
    for lo, hi in bands:
        b = [r for r in rows if lo <= r["p_cal"] < hi]
        if len(b) >= min_samples:
            wr = sum(r["won"] for r in b) / len(b)
            ap = sum(r["price"] for r in b) / len(b)
            edge = wr - ap
            gates.append(BandGate(lo, hi, len(b), round(edge, 4), edge > 0))
        else:
            gates.append(BandGate(lo, hi, len(b), None, True))
    return gates


# ---------------------------------------------------------------------------
# The persisted artifact + runtime pipeline
# ---------------------------------------------------------------------------

@dataclass
class CalibrationArtifact:
    method: str                              # "isotonic" | "platt"
    shrinkage_w: float                       # tuned out-of-sample
    bands: List[BandGate] = field(default_factory=list)
    isotonic_blocks: List[IsoBlock] = field(default_factory=list)
    platt: Optional[PlattParams] = None
    version: int = 1
    created_utc: str = ""
    train: dict = field(default_factory=dict)   # {n, ts_lo, ts_hi}
    tune: dict = field(default_factory=dict)
    min_band_samples: int = MIN_BAND_SAMPLES

    # -- probability path -------------------------------------------------
    def calibrate(self, p_raw: float) -> float:
        """Raw model probability -> calibrated probability."""
        p = _clamp01(p_raw)
        if self.method == "platt" and self.platt is not None:
            return _clamp01(self.platt.predict(p))
        return _clamp01(isotonic_predict(self.isotonic_blocks, p))

    def final(self, p_raw: float, market_price: float,
              w: Optional[float] = None) -> float:
        """Calibrated probability shrunk toward the market price.

        p_final = w * p_calibrated + (1 - w) * market_price. The market
        price is the venue's own probability estimate; shrinking toward
        it is the standard guard against model overconfidence."""
        w = self.shrinkage_w if w is None else min(1.0, max(0.0, w))
        return _clamp01(w * self.calibrate(p_raw)
                        + (1.0 - w) * _clamp01(market_price))

    # -- band gating ------------------------------------------------------
    def band_for(self, p_cal: float) -> Optional[BandGate]:
        for g in self.bands:
            if g.lo <= p_cal < g.hi:
                return g
        return None

    def band_enabled(self, p_cal: float) -> bool:
        g = self.band_for(p_cal)
        return True if g is None else g.enabled

    # -- persistence ------------------------------------------------------
    def to_dict(self) -> dict:
        return {
            "version": self.version,
            "created_utc": self.created_utc,
            "method": self.method,
            "shrinkage_w": self.shrinkage_w,
            "min_band_samples": self.min_band_samples,
            "train": self.train,
            "tune": self.tune,
            "isotonic_blocks": [b.to_dict() for b in self.isotonic_blocks],
            "platt": None if self.platt is None else self.platt.to_dict(),
            "bands": [g.to_dict() for g in self.bands],
        }

    @staticmethod
    def from_dict(d: dict) -> "CalibrationArtifact":
        return CalibrationArtifact(
            method=d["method"],
            shrinkage_w=float(d["shrinkage_w"]),
            bands=[BandGate.from_dict(g) for g in d.get("bands", [])],
            isotonic_blocks=[IsoBlock.from_dict(b)
                             for b in d.get("isotonic_blocks", [])],
            platt=(None if d.get("platt") is None
                   else PlattParams.from_dict(d["platt"])),
            version=int(d.get("version", 1)),
            created_utc=d.get("created_utc", ""),
            train=d.get("train", {}),
            tune=d.get("tune", {}),
            min_band_samples=int(d.get("min_band_samples", MIN_BAND_SAMPLES)),
        )

    def save(self, path: str) -> None:
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(self.to_dict(), fh, indent=2)

    @staticmethod
    def load(path: str) -> "CalibrationArtifact":
        with open(path, encoding="utf-8") as fh:
            return CalibrationArtifact.from_dict(json.load(fh))


def load_artifact(path: str) -> Optional[CalibrationArtifact]:
    """Load an artifact if present and parseable; None otherwise.
    The strategy treats None as 'pipeline unavailable' and falls back
    to the legacy probability path (never crashes the signal loop)."""
    try:
        if os.path.exists(path):
            return CalibrationArtifact.load(path)
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return None


# ---------------------------------------------------------------------------
# Signal smoothing (task 7 / H-20261114-2): Hamming-weighted smoothing of
# p_final + debounce. Operates ONLY on the final (calibrated, shrunk)
# probability. See tools/calibration_backtest.py and the PR description
# for the lag assessment: this is flag-gated OFF by default because the
# measured entry slippage vs ask is ~0 and the latency model says added
# delay costs expected drift; it exists so the researcher can A/B it in
# shadow/replay rather than asserting a benefit.
# ---------------------------------------------------------------------------

def hamming_weights(n: int) -> List[float]:
    if n <= 1:
        return [1.0]
    return [0.54 - 0.46 * math.cos(2.0 * math.pi * i / (n - 1))
            for i in range(n)]


class HammingSmoother:
    """Hamming-window weighted mean over the last n values of a series."""

    def __init__(self, n: int = 9):
        self.n = max(1, n)
        self._buf: Deque[float] = deque(maxlen=self.n)

    def push(self, x: float) -> float:
        self._buf.append(x)
        w = hamming_weights(len(self._buf))
        tot = sum(w)
        return sum(wi * xi for wi, xi in zip(w, self._buf)) / tot

    def reset(self) -> None:
        self._buf.clear()


class Debouncer:
    """True only after the condition has held for k consecutive calls."""

    def __init__(self, k: int = 3):
        self.k = max(1, k)
        self._streak = 0

    def push(self, ok: bool) -> bool:
        self._streak = self._streak + 1 if ok else 0
        return self._streak >= self.k

    def reset(self) -> None:
        self._streak = 0
