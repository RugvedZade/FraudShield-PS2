import json
import os
from pathlib import Path

import numpy as np
import xgboost as xgb

from common.features import FEATURES

MODELS = Path(os.getenv("MODEL_ROOT", "/workspace/ml/models"))


class Model:
    def __init__(self, version):
        path = MODELS / version
        self.config = json.loads((path / "evaluation.json").read_text())
        if self.config["features"] != list(FEATURES):
            raise ValueError("Incompatible model feature order")
        self.version = version
        self.booster = xgb.Booster(params={"nthread": 1})
        self.booster.load_model(path / "model.ubj")

    def score(self, values, device_blocked, amount):
        return self.score_many([(values, device_blocked, amount)])[0]

    def score_many(self, rows):
        if not rows:
            return []
        matrix = xgb.DMatrix(
            np.asarray([[values[k] for k in FEATURES] for values, _, _ in rows], dtype=np.float32),
            feature_names=list(FEATURES), nthread=1)
        probabilities = self.booster.predict(matrix)
        contributions = self.booster.predict(matrix, pred_contribs=True)
        return [self._decision(values, blocked, amount, float(prob), impacts[:-1])
                for (values, blocked, amount), prob, impacts in zip(rows, probabilities, contributions, strict=True)]

    def _decision(self, values, device_blocked, amount, probability, impacts):
        reasons = [{"feature": FEATURES[i], "contribution": float(impacts[i]), "value": values[FEATURES[i]]}
                   for i in np.argsort(-abs(impacts))[:3]]
        threshold = self.config["threshold"]
        decision = "APPROVE"
        rules = []
        if probability >= threshold:
            rules.append("model_hold_threshold")
            decision = "HOLD"
        if values["sim_change_24h"] and amount >= float(os.getenv("SIM_HOLD_AMOUNT", "25000")):
            rules.append("recent_sim_high_amount")
            decision = "HOLD"
        if values["txn_count_5m"] >= int(os.getenv("FANOUT_HOLD_COUNT", "10")) and values["new_payee"]:
            rules.append("velocity_new_payee")
            decision = "HOLD"
        if probability >= max(threshold, float(os.getenv("BLOCK_THRESHOLD", "0.9"))):
            rules.append("model_block_threshold")
            decision = "BLOCK"
        if device_blocked:
            rules.append("blocked_device")
            decision = "BLOCK"
        return probability, reasons, decision, rules
