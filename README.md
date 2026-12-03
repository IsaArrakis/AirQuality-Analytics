# AirQuality Analytics

Plataforma acadêmica de Big Data e NoSQL para explorar uma série **histórica** de qualidade do ar. A mesma base pode ser consultada por dia, por evento de alerta ou pela versão que o processamento produziu. O exemplo completo tem 6.941 medições e 341 dias com indicadores.

![Arquitetura, da ingestão do CSV ao dashboard](docs/arquitetura.svg)

## Como os dados chegam ao painel

1. O **MinIO** guarda o arquivo `air-quality/airquality.csv`. O producer Python envia uma mensagem por registro a um tópico **Kafka** dedicado à execução. O cluster tem dois brokers e usa **ZooKeeper** para coordenação.
2. O **Airflow 2.10.5** orquestra cinco tarefas. `criar_topico` e `ingerir_dados` preparam a entrada. `processar_lakehouse` usa **PySpark 3.5.3**, **Java 17** e **Delta Lake 3.3.2** para gravar o Lakehouse no MinIO. `validar_saida` confere o resultado antes de `carregar_mongodb`.
3. A camada **Bronze** guarda a mensagem original, o tópico, a partição e o offset. A **Silver** converte datas e medidas, trata o marcador de ausência `-200` e descarta registros sem timestamp válido. A **Gold** agrega indicadores diários e produz um relatório de qualidade e uma tabela de alertas.
4. Cada tabela Delta mantém seu próprio log de transações. Ao concluir as cinco tabelas, o Spark publica um manifesto com suas versões e contagens. O carregador abre os snapshots desse manifesto, valida a Gold em `airquality_delta_teste` e publica o conjunto no **MongoDB 7**. O banco oferece as consultas `indicadores`, `qualidade` e `alertas`. A origem fica em `lakehouse_origem`.
5. A **FastAPI** consulta MongoDB e Delta e publica o contrato no Swagger. O **Streamlit** usa MongoDB nas análises, a FastAPI na página Lakehouse e a API do Airflow no monitoramento. Os gráficos **Plotly** de séries usam SVG. **Docker Compose** conecta os serviços pela rede `mybridge`.

## Instalação

No Arch Linux, são necessários Git, Bash, curl, Python 3, Docker Engine em execução e Docker Compose v2.24 ou posterior. O usuário precisa conseguir executar `docker info`. Java, Spark e os pacotes da aplicação são instalados nas imagens. A primeira construção precisa de internet e espaço para as imagens, os dados e as dependências Maven do Spark.

```bash
git clone https://github.com/IsaArrakis/AirQuality-Analytics.git
cd AirQuality-Analytics
cp -n .env.example .env
chmod 600 .env
```

Edite `.env` e preencha `MINIO_ACCESS_KEY` e `MINIO_SECRET_KEY`. Numa instalação existente, use as credenciais atuais. Para o MinIO novo, escolha usuário e senha próprios, com ao menos oito caracteres na senha. O arquivo é lido pelo Bash. Use aspas simples em volta dos valores que contêm espaços ou caracteres especiais.

**Instalação existente.** Atualize seu checkout com `git pull --ff-only`. Antes de atualizar imagens, faça os backups de MongoDB e Airflow descritos nos guias. Os scripts consultam os rótulos dos contêineres Compose em `mybridge` para localizar os arquivos e o nome de projeto, inclusive quando os serviços estão parados. `./status.sh` exibe os caminhos encontrados. Verifique se correspondem à instalação que contém seus dados. [Backup do MongoDB](LAKEHOUSE.md) · [Backup do Airflow](airflow/INICIALIZACAO.md)

Se os contêineres de Kafka ou MinIO foram removidos, informe no `.env` o caminho absoluto de seus arquivos em `KAFKA_COMPOSE` ou `MINIO_COMPOSE`. Na referência da disciplina, eles ficam em `kafka/docker-compose.yml` e `minio/docker-compose.yml`. Se o projeto Compose original tinha nome personalizado e seus contêineres foram removidos, informe também `KAFKA_PROJETO`, `MINIO_PROJETO`, `MONGODB_PROJETO` ou `AIRFLOW_PROJETO`, conforme o serviço. O nome seleciona os volumes. Instalações iniciadas manualmente por `docker run` exigem identificar seus volumes e associá-los ao Compose antes de usar os scripts. [Repositório da disciplina](https://github.com/klaytoncastro/idp-bigdata/tree/2828b3282fb6499937718c11cbc143783373669c)

**Computador novo.** O repositório inclui `infra/kafka/compose.yaml` e `infra/minio/compose.yaml`. Para abastecer um bucket vazio, obtenha o CSV utilizado na validação e ajuste `CSV_LOCAL='airquality.csv'` no `.env`.

```bash
curl -fL https://raw.githubusercontent.com/klaytoncastro/idp-bigdata/2828b3282fb6499937718c11cbc143783373669c/pipeline/airquality.csv -o airquality.csv
echo 'e301116d00acaf346b6006ceb451981292ffd0f56547ae68a1ccddf90377fecc  airquality.csv' | sha256sum -c -
```

## Iniciar, testar e parar

```bash
./start.sh
./status.sh
./test.sh --executar-dag
```

O início valida as configurações Compose, prepara as imagens e a rede, verifica o MinIO, o CSV, os dois brokers e o MongoDB, e aguarda o Airflow, a API e o painel. Um CSV já presente no bucket é reutilizado. O volume `airquality-spark-ivy` guarda as dependências do processamento. Em uma instalação com todas as imagens já atualizadas, `./start.sh --sem-build` evita a reconstrução.

`./test.sh --executar-dag` habilita a DAG, dispara uma execução identificável, aguarda as tarefas e testa os serviços com os resultados publicados. **Essa opção grava novas versões Delta.** Para conferir a publicação existente após uma DAG bem-sucedida, use `./test.sh`. Execute a conferência com a carga já estabilizada, pois ela compara os snapshots atuais ao MongoDB publicado.

```bash
./stop.sh
```

A parada utiliza `docker compose stop` na ordem inversa. Kafka e MinIO de projetos externos continuam em execução por padrão. Para pará-los também, use `./stop.sh --incluir-infra-externa`. Uma nova chamada a `./start.sh` reutiliza os volumes.

**Acesso ao Airflow.** Uma instalação nova precisa de um administrador para a interface e de um Viewer para o painel. Os comandos abaixo solicitam as senhas no terminal. Execute-os apenas para usuários que ainda precisam ser criados e substitua o endereço ilustrativo pelo seu.

```bash
docker exec -it airquality-airflow airflow users create --username admin --firstname Admin --lastname Local --role Admin --email admin@example.org
docker exec -it airquality-airflow airflow users create --username dashboard --firstname Painel --lastname Local --role Viewer --email painel@example.org
cp -n streamlit/.env.monitor.example streamlit/.env.monitor
chmod 600 streamlit/.env.monitor
```

Preencha o arquivo de monitoramento com a conta Viewer. Execute `./start.sh --sem-build` para o Compose aplicar a configuração. Na instalação de Isabela, reutilize o Viewer e o arquivo de credenciais existentes.

| Serviço | Endereço local | O que consultar |
| --- | --- | --- |
| Streamlit | http://localhost:8501 | Visão geral, análise ambiental, alertas, qualidade, monitoramento e Lakehouse |
| FastAPI / Swagger | http://localhost:8000/docs | Contrato e execução de consultas |
| Airflow | http://localhost:8080 | DAG, tarefas, horários e logs |
| MinIO | http://localhost:9001 | CSV, tabelas e manifestos. API S3 na porta 9000 |

## Alertas e Time Travel

Para CO, NO₂, NOx e benzeno, o Spark estima o percentil 95 das concentrações válidas, com erro relativo de quantil de 0,001. Uma medição gera um evento para cada poluente cujo valor **supera** o respectivo limiar. O registro contém horário, poluente, valor e limite calculado. A interpretação é estatística. Limites legais de exposição dependem de outros critérios.

Na base completa, os 1.400 alertas se dividem em 343 de CO, 352 de NO₂, 354 de NOx e 351 de benzeno. No histórico informado para a instalação original, a v0 tem **1.046 alertas** e a v1 tem **1.400**. A correção da chave NOx acrescentou **354 eventos**, uma variação de **33,84%** sobre a v0. Esses números identificam aquele histórico específico. Em uma instalação nova, a primeira carga corrigida já pode gravar os 1.400 eventos na v0.

Para demonstrar, abra **Lakehouse → alertas**, selecione a origem e o destino e observe a diferença por poluente. Em **Registros históricos**, selecione uma versão, filtre e baixe o CSV. A leitura usa o log Delta para selecionar os arquivos ativos naquela versão. [Detalhes da publicação e recuperação](LAKEHOUSE.md)

### Reprodutibilidade do histórico de versões

As versões históricas apresentadas nas evidências foram geradas durante o desenvolvimento e os testes do projeto. Elas permanecem armazenadas no MinIO do ambiente original.

Em uma nova instalação, o Lakehouse iniciará seu próprio histórico de versões, utilizando o dataset original disponibilizado neste repositório e o código de processamento já corrigido.

Por esse motivo, a primeira execução poderá apresentar 1.400 alertas na versão 0. Novas execuções do pipeline gerarão novas versões, que poderão ser consultadas e comparadas pela interface. Caso os dados e as regras de processamento permaneçam iguais, as quantidades de registros também poderão permanecer iguais.

Essa diferença é esperada e não representa uma falha no Time Travel. As evidências incluídas no projeto demonstram o histórico real produzido durante seu desenvolvimento.

## Endpoints da API

Todas as rotas abaixo utilizam GET. Em `{tabela}`, a API aceita `registros`, `medicoes`, `indicadores`, `qualidade` e `alertas`. Datas de filtro seguem `AAAA-MM-DD`.

| Rota | Conteúdo e filtros |
| --- | --- |
| `/health` | Conectividade com MongoDB |
| `/resumo` | Dias, medições, alertas, período e médias diárias |
| `/indicadores` | Indicadores por dia, com `inicio`, `fim`, `limite` e `offset` |
| `/alertas` | Eventos, com os mesmos filtros e `poluente` |
| `/qualidade` | Relatório da carga publicada |
| `/lakehouse/tabelas` | Camadas, versões atuais e contagens |
| `/lakehouse/tabelas/{tabela}/historico` | Transações e horários UTC, com paginação |
| `/lakehouse/tabelas/{tabela}/versoes/{versao}` | Prévia paginada, busca e filtro de poluente em alertas |
| `/lakehouse/tabelas/{tabela}/versoes/{versao}/csv` | Todas as linhas correspondentes aos filtros |
| `/lakehouse/tabelas/{tabela}/comparar?origem=0&destino=1` | Contagens, diferenças e distribuição por poluente em alertas |
| `/docs`, `/openapi.json` | Swagger interativo e especificação da API |

## Estrutura e entrega

`producer/`, `spark/` e `mongodb/` contêm os jobs. `airflow/` reúne a DAG e a inicialização. `lakehouse/` contém o leitor de snapshots usado pelo carregador e pela API. `api/` e `streamlit/` expõem as consultas. `infra/` e `scripts/` apoiam a execução local. `tests/` contém testes de integração de leitura. `evidencias/` reúne capturas de diferentes etapas do projeto. As capturas antigas de Parquet documentam a arquitetura anterior.

O relatório descreve os testes, os resultados e as capturas para a apresentação. O guia V3 foi mantido como histórico do painel. [Relatório e checklist](docs/VALIDACAO.md) · [Guia anterior](INSTALACAO_V3.md)

Para compactar o conteúdo publicado, execute na raiz do repositório:

```bash
git archive --format=zip --prefix=AirQuality-Analytics/ -o ../AirQuality-Analytics-entrega.zip HEAD
```

O ZIP contém os arquivos versionados, os exemplos de configuração, a documentação e as evidências. Os dados e as versões locais do MinIO ficam nos volumes da instalação.
