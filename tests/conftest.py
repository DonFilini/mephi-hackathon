"""Изолированная база PostgreSQL для двух полноценных наборов интеграционных тестов."""
import os
from pathlib import Path
import socket
import subprocess
import psycopg
import pytest

@pytest.fixture(scope="module")
def isolated_dsn(tmp_path_factory):
    custom = os.getenv("TELECOM_TEST_DSN")
    if custom:
        with psycopg.connect(custom) as conn:
            existing = conn.execute("""
                SELECT nspname FROM pg_namespace
                WHERE nspname IN ('bronze','silver','quarantine','etl')
            """).fetchall()
        if existing:
            pytest.fail("TELECOM_TEST_DSN должен указывать на отдельную пустую базу данных (обнаружены схемы ETL)")
        yield custom
        return

    if not hasattr(os, "geteuid") or os.geteuid() == 0:
        pytest.skip("Для интеграционных тестов PostgreSQL в Windows или с правами root задайте пустой TELECOM_TEST_DSN")
    package = pytest.importorskip("pgserver")
    pg_bin = Path(package.__file__).parent / "pginstall/bin"
    work = tmp_path_factory.mktemp("pg")
    pgdata = work / "pgdata"
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    # Слушать только loopback; база временная. TCP также подходит средам без доступа к Unix-сокетам.
    subprocess.run([str(pg_bin/"initdb"), "-D", str(pgdata), "-U", "postgres", "--auth=trust",
                    "--encoding=UTF8"], check=True, capture_output=True)
    subprocess.run([str(pg_bin/"pg_ctl"), "-D", str(pgdata), "-l", str(work/"pg.log"),
                    "-o", f"-h 127.0.0.1 -p {port} -c unix_socket_directories='' -c shared_buffers=64MB",
                    "-w", "start"], check=True, capture_output=True)
    try:
        yield f"postgresql://postgres@127.0.0.1:{port}/postgres"
    finally:
        subprocess.run([str(pg_bin/"pg_ctl"), "-D", str(pgdata), "stop", "-m", "fast"],
                       check=False, capture_output=True)

