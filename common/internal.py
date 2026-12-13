"""Authenticate Spark's calls to the local scoring and batch routes."""
import os
import secrets
from pathlib import Path

TOKEN_PATH = Path(os.getenv("DATA_ROOT","/workspace/data"))/".internal"/"service-token"


def initialize_token():
    TOKEN_PATH.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(TOKEN_PATH, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o640)
    except FileExistsError:
        pass
    else:
        with os.fdopen(fd, "w") as out:
            out.write(secrets.token_urlsafe(48))
    if len(TOKEN_PATH.read_text().strip()) < 48:
        raise RuntimeError("Invalid local service token")


def headers():
    return {"Content-Type":"application/json","X-Service-Token":TOKEN_PATH.read_text().strip()}
