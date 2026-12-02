"""Supervisiona webserver e scheduler do Airflow com PIDs por inicialização."""
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time

from airflow import __version__
from airflow.configuration import conf
from sqlalchemy.engine import make_url


def backup_sqlite():
    url = make_url(conf.get("database", "sql_alchemy_conn"))
    if url.get_backend_name() != "sqlite" or not url.database or url.database == ":memory:":
        return
    origem = Path(url.database)
    if not origem.is_file():
        return
    destino = origem.parent / "backups" / f"airflow-antes-{__version__}.sqlite"
    destino.parent.mkdir(mode=0o700, exist_ok=True)
    if destino.exists():
        return
    # O backup online inclui o WAL e é publicado somente após a cópia completa.
    temporario = destino.with_suffix(".tmp")
    try:
        with sqlite3.connect(f"{origem.resolve().as_uri()}?mode=ro", uri=True) as fonte:
            with sqlite3.connect(temporario) as copia:
                fonte.backup(copia)
        temporario.chmod(0o600)
        temporario.replace(destino)
    finally:
        temporario.unlink(missing_ok=True)
    print("Backup SQLite anterior à migração concluído.", flush=True)


def main():
    processos = []
    parando = False

    def encerrar(signum, frame):
        nonlocal parando
        parando = True
        for processo in processos:
            if processo.poll() is None:
                try:
                    os.killpg(processo.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass

    def iniciar(*argumentos):
        processo = subprocess.Popen(["airflow", *argumentos], start_new_session=True)
        processos.append(processo)
        return processo

    signal.signal(signal.SIGTERM, encerrar)
    signal.signal(signal.SIGINT, encerrar)
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="airquality-airflow-") as runtime:
        try:
            backup_sqlite()
            if parando:
                return 0
            migracao = iniciar("db", "migrate")
            codigo = migracao.wait()
            if parando:
                return 0
            if codigo:
                return 1
            scheduler = iniciar("scheduler", "--pid", f"{runtime}/scheduler.pid")
            webserver = iniciar("webserver", "--pid", f"{runtime}/webserver.pid")
            while not parando:
                for nome, processo in (("scheduler", scheduler), ("webserver", webserver)):
                    codigo = processo.poll()
                    if codigo is not None:
                        print(f"Airflow {nome} terminou com código {codigo}. Reinicialização necessária.",
                              file=sys.stderr, flush=True)
                        return 1
                time.sleep(1)
            return 0
        finally:
            encerrar(None, None)
            limite = time.monotonic() + 20
            for processo in processos:
                try:
                    processo.wait(timeout=max(0, limite - time.monotonic()))
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(processo.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    processo.wait()


if __name__ == "__main__":
    sys.exit(main())
