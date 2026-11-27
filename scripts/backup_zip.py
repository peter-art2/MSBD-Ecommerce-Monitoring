"""Skrip backup penuh PostgreSQL (pg_dump) + MongoDB (JSON) ke dalam arsip ZIP."""

import shutil
import subprocess
import zipfile
from datetime import datetime
from pathlib import Path

from bson import json_util
from pymongo import MongoClient

from src.config import BASE_DIR, MONGO_DB, MONGO_URI, PG_CONFIG
from src.logger import get_logger

logger = get_logger("backup_zip", "backup_zip.log")

BACKUP_DIR = BASE_DIR / "backups"
SQL_DIR = BASE_DIR / "sql"


def export_postgres_ddl() -> Path:
    """Mengekspor DDL skema PostgreSQL ke sql/schema_postgres.sql."""
    SQL_DIR.mkdir(parents=True, exist_ok=True)
    ddl_path = SQL_DIR / "schema_postgres.sql"
    cmd = [
        "docker",
        "exec",
        "msbd-postgres",
        "pg_dump",
        "-U",
        PG_CONFIG["user"],
        "-d",
        PG_CONFIG["dbname"],
        "--schema-only",
        "--no-owner",
        "--no-privileges",
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, check=True)
    ddl_path.write_text(res.stdout, encoding="utf-8")
    logger.info("DDL PostgreSQL diekspor ke %s", ddl_path)
    return ddl_path


def run_backup() -> Path:
    """Membuat backup PostgreSQL + MongoDB dalam satu file ZIP terverifikasi."""
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    stage_dir = BACKUP_DIR / f"_stage_{ts}"
    stage_dir.mkdir(parents=True, exist_ok=True)

    try:
        # 1. Export DDL ke sql/schema_postgres.sql
        export_postgres_ddl()

        # 2. Full pg_dump PostgreSQL
        pg_dump_path = stage_dir / "olist_postgres_full.sql"
        cmd = [
            "docker",
            "exec",
            "msbd-postgres",
            "pg_dump",
            "-U",
            PG_CONFIG["user"],
            "-d",
            PG_CONFIG["dbname"],
            "--no-owner",
            "--no-privileges",
        ]
        with pg_dump_path.open("wb") as f:
            subprocess.run(cmd, stdout=f, check=True)
        logger.info("pg_dump selesai (%d bytes)", pg_dump_path.stat().st_size)

        # 3. Export koleksi MongoDB ke JSON
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        try:
            db = client[MONGO_DB]
            for coll_name in ("products", "reviews"):
                out_json = stage_dir / f"mongo_{coll_name}.json"
                docs = list(db[coll_name].find({}))
                out_json.write_text(json_util.dumps(docs, indent=2), encoding="utf-8")
                logger.info("Export MongoDB %s: %d dokumen", coll_name, len(docs))
        finally:
            client.close()

        # 4. Kemas ke ZIP dan verifikasi integritas CRC
        zip_path = BACKUP_DIR / f"olist_backup_{ts}.zip"
        with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            for item in stage_dir.iterdir():
                zf.write(item, arcname=item.name)

        with zipfile.ZipFile(zip_path, "r") as zf:
            bad_file = zf.testzip()
            if bad_file is not None:
                raise RuntimeError(f"Arsip ZIP korup pada file: {bad_file}")

        logger.info("Backup ZIP terverifikasi selesai: %s (%.2f MB)", zip_path, zip_path.stat().st_size / (1024 * 1024))
        return zip_path
    finally:
        shutil.rmtree(stage_dir, ignore_errors=True)


if __name__ == "__main__":
    path = run_backup()
    print(f"Backup berhasil: {path}")
