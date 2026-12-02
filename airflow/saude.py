"""O endpoint /health responde 200 mesmo quando o scheduler está indisponível."""
import json
import sys
from urllib.request import urlopen

from airflow.configuration import conf

try:
    porta = conf.getint("webserver", "web_server_port")
    with urlopen(f"http://127.0.0.1:{porta}/health", timeout=5) as resposta:
        saude = json.load(resposta)
    saudavel = all(saude.get(item, {}).get("status") == "healthy"
                   for item in ("metadatabase", "scheduler"))
except Exception:
    saudavel = False

sys.exit(0 if saudavel else 1)
