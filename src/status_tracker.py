"""Utilitas pencatatan status aktual proses pipeline (Producer, Consumer, Scheduler)."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psutil

from src.config import LOG_DIR


def _status_file(component: str) -> Path:
    return Path(LOG_DIR) / f"{component}_status.json"


def write_component_status(component: str, data: dict[str, Any]) -> None:
    """Menulis status komponen secara atomik ke file JSON di logs/."""
    path = _status_file(component)
    tmp_path = path.with_suffix(".tmp")
    payload = {
        "component": component,
        "pid": os.getpid(),
        "updated_at": datetime.now(timezone.utc).replace(tzinfo=None).isoformat(),
        **data,
    }
    tmp_path.write_text(json.dumps(payload, default=str), encoding="utf-8")
    tmp_path.replace(path)


def read_component_status(component: str, stale_seconds: int = 30) -> dict[str, Any]:
    """Membaca status komponen dan memverifikasi apakah PID proses masih aktif."""
    path = _status_file(component)
    if not path.exists():
        return {"state": "not_started", "is_alive": False}

    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {"state": "unknown", "is_alive": False}

    pid = data.get("pid")
    is_alive = bool(pid and psutil.pid_exists(int(pid)))

    # Jika proses sudah mati tetapi status masih 'running', koreksi ke 'stopped'
    raw_state = data.get("state", "unknown")
    if raw_state == "running" and not is_alive:
        data["state"] = "stopped"
    elif raw_state == "running" and is_alive:
        # Cek apakah heartbeat masih segar
        updated_str = data.get("updated_at")
        if updated_str:
            try:
                updated_dt = datetime.fromisoformat(updated_str)
                age = (datetime.now(timezone.utc).replace(tzinfo=None) - updated_dt).total_seconds()
                if age > stale_seconds and component != "scheduler":
                    data["state"] = "idle"
            except ValueError:
                pass

    data["is_alive"] = is_alive
    return data
