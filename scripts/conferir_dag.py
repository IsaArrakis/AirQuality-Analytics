import sys
import time
from airflow.models import DagRun
from airflow.utils.session import create_session

prazo = time.monotonic() + 5 * 30 * 60
while time.monotonic() < prazo:
    with create_session() as sessao:
        run = sessao.query(DagRun).filter_by(dag_id="airquality_pipeline", run_id=sys.argv[1]).one()
        if run.state in ("success", "failed"):
            tarefas = {t.task_id: t.state for t in run.get_task_instances(session=sessao)}
            print(run.run_id, run.state, tarefas, flush=True)
            sys.exit(0 if run.state == "success" and tarefas and all(
                estado == "success" for estado in tarefas.values()) else 1)
    time.sleep(5)
sys.exit("Tempo excedido aguardando a DAG.")
