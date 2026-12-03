"""Testes de leitura para a instalação em execução, após a publicação da DAG."""
import csv
import io
import json
import os
import unittest
from collections import Counter
from datetime import datetime, timezone
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import urlopen

BASE = os.getenv("AIRQUALITY_API_URL", "http://localhost:8000").rstrip("/")


def obter(caminho, **params):
    with urlopen(f"{BASE}{caminho}?{urlencode(params)}", timeout=45) as resposta:
        return resposta.read()


def consultar(caminho, **params):
    return json.loads(obter(caminho, **params))


class LakehouseAPI(unittest.TestCase):
    def test_gold_e_consumidores(self):
        self.assertEqual(consultar("/health")["status"], "ok")
        catalogo = {r["tabela"]: r for r in consultar("/lakehouse/tabelas")}
        self.assertEqual(set(catalogo), {"registros", "medicoes", "indicadores", "qualidade", "alertas"})
        resumo = consultar("/resumo")
        self.assertEqual(catalogo["medicoes"]["registros"], resumo["medicoes"])
        self.assertEqual(catalogo["registros"]["registros"], consultar("/qualidade")["registros_recebidos"])
        for nome in ("indicadores", "alertas"):
            self.assertEqual(catalogo[nome]["registros"], consultar("/" + nome, limite=1)["total"])
        schema = consultar("/openapi.json")["paths"]
        self.assertIn("/lakehouse/tabelas/{tabela}/comparar", schema)
        self.assertIn(b"Swagger UI", obter("/docs"))

    def test_conteudo_gold_e_chaves_unicas(self):
        def ler_tudo(url):
            pagina = consultar(url, limite=1000)
            itens = list(pagina["dados"])
            for offset in range(1000, pagina["total"], 1000):
                itens.extend(consultar(url, limite=1000, offset=offset)["dados"])
            self.assertEqual(len(itens), pagina["total"])
            return itens

        def normalizar(documentos, nome):
            linhas = []
            for original in documentos:
                linha = original.copy()
                if nome == "indicadores":
                    # O BSON representa a data diária à meia-noite.
                    linha["dia"] = datetime.fromisoformat(linha["dia"]).isoformat()
                elif nome == "alertas":
                    instante = datetime.fromisoformat(linha["timestamp"])
                    if instante.tzinfo is None:
                        instante = instante.replace(tzinfo=timezone.utc)
                    linha["timestamp"] = instante.astimezone(timezone.utc).isoformat()
                linhas.append(json.dumps(linha, sort_keys=True, allow_nan=False))
            return Counter(linhas)

        catalogo = {r["tabela"]: r["versao"] for r in consultar("/lakehouse/tabelas")}
        for nome in ("indicadores", "qualidade", "alertas"):
            with self.subTest(tabela=nome):
                delta = ler_tudo(f"/lakehouse/tabelas/{nome}/versoes/{catalogo[nome]}")
                mongo = [consultar("/qualidade")] if nome == "qualidade" else ler_tudo("/" + nome)
                self.assertTrue(normalizar(delta, nome) == normalizar(mongo, nome),
                                f"Valores ou campos divergentes em {nome}.")
                if nome == "indicadores":
                    self.assertEqual(len({r["dia"] for r in mongo}), len(mongo))
                elif nome == "alertas":
                    self.assertEqual(len({(r["poluente"], r["timestamp"]) for r in mongo}), len(mongo))
                else:
                    self.assertEqual(len(delta), 1)

    def test_time_travel_e_comparacao(self):
        prefixo = "/lakehouse/tabelas/alertas"
        historico = consultar(prefixo + "/historico", limite=2)["dados"]
        self.assertTrue(historico)
        self.assertTrue(all(r["gravado_em"] and r["operacao"] for r in historico))
        origem, destino = historico[-1]["versao"], historico[0]["versao"]
        comparacao = consultar(prefixo + "/comparar", origem=origem, destino=destino)
        for lado, versao in [("origem", origem), ("destino", destino)]:
            recurso = f"{prefixo}/versoes/{versao}"
            pagina = consultar(recurso, limite=1)
            csv_texto = obter(recurso + "/csv").decode("utf-8-sig")
            poluentes = Counter(r["poluente"] for r in csv.DictReader(io.StringIO(csv_texto), delimiter=";"))
            self.assertEqual(sum(poluentes.values()), pagina["total"])
            self.assertEqual(comparacao[lado], pagina["total"])
            for p, item in comparacao["por_poluente"].items():
                self.assertEqual(item[lado], poluentes[p])
        delta = comparacao["destino"] - comparacao["origem"]
        self.assertEqual(comparacao["diferenca_absoluta"], abs(delta))
        self.assertEqual(comparacao["diferenca"], delta)
        if comparacao["origem"]:
            self.assertAlmostEqual(comparacao["percentual"], 100 * delta / comparacao["origem"])
        else:
            self.assertIsNone(comparacao["percentual"])

    def test_filtro_paginacao_e_csv(self):
        prefixo = "/lakehouse/tabelas/alertas"
        versao = consultar(prefixo + "/historico", limite=1)["dados"][0]["versao"]
        recurso = f"{prefixo}/versoes/{versao}"
        selecionado = consultar(recurso, limite=1)["dados"]
        if not selecionado:
            self.skipTest("A versão consultada não contém alertas.")
        filtros = {"poluente": selecionado[0]["poluente"], "busca": selecionado[0]["timestamp"][:4]}
        pagina = consultar(recurso, limite=2, **filtros)
        exportado = list(csv.DictReader(io.StringIO(obter(recurso + "/csv", **filtros).decode("utf-8-sig")),
                                        delimiter=";"))
        self.assertGreater(pagina["total"], 0)
        self.assertEqual(pagina["total"], len(exportado))
        self.assertTrue(all(r["poluente"] == filtros["poluente"] for r in exportado))
        self.assertEqual(consultar(recurso, offset=1, limite=1, **filtros)["dados"], pagina["dados"][1:2])
        self.assertEqual(consultar(recurso, offset=pagina["total"], **filtros)["retornados"], 0)

    def test_validacao(self):
        for caminho, status in [
            ("/lakehouse/tabelas/desconhecida/historico", 422),
            ("/lakehouse/tabelas/alertas/versoes/-1", 422),
            ("/lakehouse/tabelas/alertas/versoes/2147483647", 404),
            ("/lakehouse/tabelas/alertas/versoes/0?limite=0", 422),
            ("/lakehouse/tabelas/medicoes/versoes/0?poluente=co", 422),
            ("/alertas?poluente=invalido", 422),
            ("/indicadores?inicio=2024-01-02&fim=2024-01-01", 422),
        ]:
            with self.subTest(caminho=caminho), self.assertRaises(HTTPError) as erro:
                with urlopen(BASE + caminho, timeout=15):
                    pass
            self.assertEqual(erro.exception.code, status)


if __name__ == "__main__":
    unittest.main()
