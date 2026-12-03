"""Teste opcional de ponta a ponta. Requer Playwright e Chromium."""
import csv
import os
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

from test_lakehouse_api import consultar


def selecionar(pagina, rotulo, opcao):
    caixa = pagina.get_by_test_id("stSelectbox").filter(has=pagina.get_by_text(rotulo, exact=True))
    caixa.get_by_role("combobox").click()
    pagina.get_by_role("option", name=str(opcao), exact=True).click()


def inteiro(n):
    return f"{n:,}".replace(",", ".")


def testar():
    recurso = "/lakehouse/tabelas/alertas"
    historico = consultar(recurso + "/historico", limite=1)
    destino = historico["dados"][0]["versao"]
    origem = consultar(recurso + "/historico", limite=1, offset=historico["total"]-1)["dados"][0]["versao"]
    comp = consultar(recurso + "/comparar", origem=origem, destino=destino)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=os.getenv("CHROMIUM_BIN"))
        pagina = browser.new_page(viewport={"width": 1440, "height": 1000}, accept_downloads=True)
        pagina.goto(os.getenv("STREAMLIT_URL", "http://localhost:8501"))
        for nome in ("Visão geral", "Análise ambiental", "Central de alertas", "Qualidade dos dados",
                     "Monitoramento", "Lakehouse"):
            pagina.get_by_text(nome, exact=True).first.click()
            expect(pagina.get_by_role("heading", name=nome, exact=True)).to_be_visible(timeout=30000)
            if nome == "Análise ambiental":
                expect(pagina.locator(".scatterlayer .js-line").first).to_be_visible()
            expect(pagina.get_by_test_id("stException")).to_have_count(0)

        selecionar(pagina, "Versão de origem", origem)
        selecionar(pagina, "Versão de destino", destino)
        metrica = pagina.get_by_test_id("stMetric").filter(has_text="Diferença absoluta")
        expect(metrica.get_by_test_id("stMetricValue")).to_have_text(inteiro(comp["diferenca_absoluta"]))
        selecionar(pagina, "Versão para consulta e exportação", destino)
        if comp["destino"]:
            previa = f"{recurso}/versoes/{destino}"
            poluente = max(comp["por_poluente"], key=lambda p: comp["por_poluente"][p]["destino"])
            nome = {"co": "CO", "nox": "NOx", "no2": "NO₂", "benzeno": "Benzeno"}[poluente]
            selecionar(pagina, "Poluente", nome)
            dados = consultar(previa, poluente=poluente, limite=1)
            if dados["total"] > 100:
                pagina.get_by_role("button", name="Próxima", exact=True).click()
                expect(pagina.get_by_text("101–", exact=False)).to_be_visible()
            ano = dados["dados"][0]["timestamp"][:4]
            campo = pagina.get_by_role("textbox", name="Pesquisar nos registros")
            campo.fill(ano)
            campo.press("Enter")
            total = consultar(previa, poluente=poluente, busca=ano, limite=1)["total"]
            expect(pagina.get_by_text(f"1–{inteiro(min(100,total))} de {inteiro(total)} registros")).to_be_visible()
            pagina.get_by_role("button", name="Preparar CSV dos resultados").click()
            with pagina.expect_download() as arquivo:
                pagina.get_by_text("Baixar CSV", exact=True).click()
            with Path(arquivo.value.path()).open(encoding="utf-8-sig") as f:
                registros = list(csv.DictReader(f, delimiter=";"))
            assert len(registros) == total and all(r["poluente"] == poluente and
                any(ano in str(v) for v in r.values()) for r in registros)
        browser.close()
    print(f"Seis páginas verificadas. Alertas v{origem}: {comp['origem']}; v{destino}: {comp['destino']}.")


if __name__ == "__main__":
    testar()
