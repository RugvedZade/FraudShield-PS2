from fastapi import FastAPI, HTTPException

from common.connections import readiness

app = FastAPI(title="FraudShield")


@app.get("/health")
def health():
    try:
        return {"status": "ready", **readiness()}
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Infrastructure unavailable") from exc
