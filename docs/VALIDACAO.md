# Validação e apresentação

Os números abaixo foram obtidos no laboratório Cloud em 3 de dezembro de 2026. A fonte foi o CSV do repositório da disciplina, identificado no README pelo commit e pelo SHA-256. O período resultante vai de 10/03/2004 a 04/04/2005.

## Resultado da execução

| Camada | Tabela | Registros |
| --- | --- | ---: |
| Bronze | registros | 6.941 |
| Silver | medicoes | 6.941 |
| Gold | indicadores | 341 |
| Gold | qualidade | 1 |
| Gold | alertas | 1.400 |

O relatório Gold registrou 6.941 recebidos e processados, zero descartados e zero horários repetidos. A contagem de alertas foi de 343 para CO, 352 para NO₂, 354 para NOx e 351 para benzeno.

O script `./test.sh --executar-dag` disparou a DAG pelo Airflow. As execuções `teste_20261203T170318_10454` e `teste_20261203T170620_17179` terminaram em `success`. A segunda ocorreu após a parada e reinicialização da pilha. Cada execução concluiu as cinco tarefas com o CSV, Kafka, Spark, Delta e MongoDB reais. O teste de leitura final consultou a versão 7.

| Verificação | Resultado observado |
| --- | --- |
| Inicialização e parada | Os scripts validaram o MinIO, a presença do CSV, os dois brokers, o MongoDB e os serviços HTTP. A retomada reutilizou o armazenamento do laboratório. Em outro MinIO isolado, o script criou o bucket vazio, importou o CSV e preservou o objeto quando recebeu um segundo arquivo local diferente. |
| Airflow | O scheduler executou os DockerOperators. O Viewer consultou o estado das tarefas pelo monitoramento do Streamlit. O teste anterior de falha abrupta do scheduler também conferiu o retorno a `healthy` e a integridade do SQLite. |
| Publicação MongoDB | O loader publicou primeiro no banco de teste, releu os documentos, comparou valores e tipos BSON com a Gold e então publicou no principal. O manifesto identifica as cinco versões. |
| Consistência e duplicidades | A suíte percorreu todas as páginas de indicadores e alertas. Conferiu o conteúdo das três coleções com o Delta, a unicidade de dia e de (poluente, timestamp) e a existência de um único relatório. |
| FastAPI e Swagger | Os cinco testes de integração passaram. Cobriram rotas ambientais, catálogo, histórico, comparação, paginação, filtros, CSV, parâmetros inválidos, especificação OpenAPI e interface Swagger. |
| Streamlit e Plotly | O Chromium abriu as seis páginas, verificou uma série SVG, comparou versões e conferiu paginação, pesquisa e conteúdo do CSV. No filtro de NOx em 2004, o CSV verificado tinha 215 eventos. |
| Time Travel | No laboratório, a v0 foi criada com 48 linhas reais e contém oito alertas. A v1 contém 1.400. Ambas continuaram consultáveis depois das gravações seguintes. Os SHA-256 dos CSVs completos das versões 0 e 1 coincidiram antes e depois de parar e reiniciar a pilha. |
| Comparação com o legado | Nos testes de migração, Parquet e Delta em UTC coincidiram nas três coleções. Uma diferença no fuso do legado foi detectada. Combinar commits de tentativas distintas também interrompeu a carga. |

O laboratório tinha disco de 7,9 GiB. Para testar o sistema completo com esse limite, os scripts utilizaram `--sem-build` com serviços em contêineres, runtimes montados e portas locais alternativas. O Airflow, os dois brokers, ZooKeeper, MinIO, Spark, MongoDB, FastAPI e Streamlit executaram o fluxo real em `mybridge`. A construção integral das imagens de produção e os volumes históricos da instalação Arch ainda precisam de conferência nessa máquina.

## Repetir os testes

1. Execute `./start.sh` e confira os projetos e caminhos com `./status.sh`.
2. Execute `./test.sh --executar-dag`. O comando informa o ID, o estado das cinco tarefas e o resultado dos testes.
3. Para testar persistência, anote as contagens e versões da página Lakehouse. Execute `./stop.sh`, `./start.sh --sem-build` e `./test.sh`. Reabra as mesmas versões e confira as consultas históricas.
4. Para rodar o teste de navegador, use um ambiente Python com Playwright e Chromium. Execute `python tests/navegacao.py`. Se o Chromium foi instalado pelo sistema, passe `CHROMIUM_BIN=/usr/bin/chromium`. Para portas alternativas, defina `STREAMLIT_URL` e `AIRQUALITY_API_URL`.

## Capturas para a apresentação

| Captura | O que deve aparecer |
| --- | --- |
| 1. Execução da DAG | Airflow com o ID da execução, as cinco tarefas, o estado `success` e os horários. |
| 2. Ingestão e publicação | Log do producer com a quantidade enviada e log de `carregar_mongodb` com as contagens conferidas nos dois bancos. |
| 3. Camadas | Página Lakehouse com as cinco tabelas, contagens e versões. No MinIO, mostre os caminhos e o manifesto correspondente. |
| 4. Histórico original | Na instalação Arch, tabela de alertas com v0 = 1.046 e v1 = 1.400, diferença de 354, variação de 33,84% e comparação por poluente. |
| 5. Consulta filtrada | Seletor de versão, poluente, busca, quantidade filtrada e CSV. |
| 6. API e análise | Swagger com resposta de comparação e uma série histórica ou mapa de calor no Streamlit. |
| 7. Monitoramento | Página Monitoramento com estado da DAG e tarefas após reiniciar o serviço. |

As capturas novas documentam o laboratório. As capturas anteriores em `evidencias/` registram etapas da evolução do projeto. [Log do producer](../evidencias/05_producer_execucao.png) · [Monitoramento](../evidencias/25_monitoramento_final.png) · [Time Travel do laboratório](../evidencias/26_time_travel_lab.png)

## Checklist do enunciado disponível

| Requisito | Situação |
| --- | --- |
| A. MongoDB integrado ao Delta, carga de teste, esquema, valores e índices | Implementado e validado. |
| B. Pipeline único e validação por execução | Implementado e validado com a DAG completa. |
| C. Página Lakehouse e Time Travel | Implementado e testado em Chromium. A captura do histórico original depende do MinIO da apresentação. |
| D. API de leitura, paginação, erros e Swagger | Implementado e testado. |
| E. Reinicialização do Airflow e preservação do SQLite | Validado em cópia isolada. Aplicação no Arch descrita no guia de inicialização. |
| F. Início, parada, status e testes | Scripts na raiz, Composes para instalação nova e identificação de instalações existentes. |
| G. Integração e persistência | Testadas em serviços reais no Cloud, com as condições descritas acima. |
| H. Documentação e entrega | README, diagrama, configuração de exemplo, evidências, checklist e instrução de compactação disponíveis. |

## Validação final

O projeto foi desenvolvido conforme os requisitos do documento Projeto – Pipeline de Dados, disponibilizado na disciplina de Big Data e NoSQL.

Em 03/12/2026, foram executados cinco testes de integração no ambiente Arch Linux, todos concluídos com sucesso. Também foi verificado o funcionamento do dashboard, da API, do MongoDB, do Lakehouse e das cinco tarefas da DAG do Airflow.

Além dos requisitos mínimos, o projeto implementa uma arquitetura Lakehouse com camadas Bronze, Silver e Gold, versionamento de dados, Time Travel, consultas históricas e um dashboard interativo para análise da qualidade do ar.
