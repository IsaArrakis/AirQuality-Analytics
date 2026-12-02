# Lakehouse do AirQuality Analytics

O produtor lê a base histórica `airquality.csv` do MinIO e envia as linhas ao Kafka. Uma única tarefa Spark grava cinco tabelas Delta. O MongoDB publica os resultados Gold para as consultas ambientais. A página **Lakehouse** e as rotas de Time Travel consultam o Delta diretamente pela FastAPI.

| Camada | Tabela | Conteúdo |
| --- | --- | --- |
| Bronze | `registros` | Mensagem original e posição no Kafka |
| Silver | `medicoes` | Medições com data, hora e variáveis tratadas |
| Gold | `indicadores` | Agregações diárias |
| Gold | `qualidade` | Contagens de processamento, ausências e horários repetidos |
| Gold | `alertas` | Concentrações acima do percentil 95 aproximado de cada poluente |

## Atualizar a instalação existente

Execute os comandos na raiz do repositório. A instalação usa a rede Docker externa `mybridge`, os brokers `kafka1:9092` e `kafka2:9093`, o serviço `minio:9000` e o objeto `air-quality/airquality.csv`. Inicie Kafka e MinIO pelos respectivos projetos Compose da instalação. O projeto de referência contém as configurações desses serviços e o CSV. [Referência da disciplina](https://github.com/klaytoncastro/idp-bigdata/tree/main/pipeline)

Use as chaves do MinIO já configuradas no seu ambiente. Para carregá-las na sessão Bash sem gravá-las no histórico:

```bash
read -rsp 'Chave de acesso do MinIO: ' MINIO_ACCESS_KEY && echo
read -rsp 'Chave secreta do MinIO: ' MINIO_SECRET_KEY && echo
export MINIO_ACCESS_KEY MINIO_SECRET_KEY
export DOCKER_GID="$(stat -c '%g' /var/run/docker.sock)"
df -h .
docker network inspect mybridge --format '{{.Name}}'
```

Mantenha o nome de projeto Compose da instalação que já possui os volumes de MongoDB e Airflow. Antes da primeira atualização, faça um backup do banco existente. O arquivo abaixo fica em uma pasta de backups fora do repositório.

```bash
docker compose -f mongodb/docker-compose.yml up -d
mkdir -p ../backups-airquality
(umask 077 && docker exec airquality-mongodb mongodump --db airquality --archive --gzip > "../backups-airquality/airquality-$(date +%Y%m%d-%H%M%S).archive.gz")
```

Construa as imagens usadas pela DAG. O comando da imagem base Spark reaproveita a versão local se ela já estiver disponível.

```bash
docker build -t airquality-producer:latest producer
docker image inspect airquality-spark:latest >/dev/null 2>&1 || docker build -t airquality-spark:latest spark
docker build -t airquality-lakehouse:latest -f spark/Dockerfile.lakehouse spark
docker build -t airquality-mongo-delta:latest -f mongodb/Dockerfile.delta .
docker compose -f airflow/docker-compose.yml -f airflow/docker-compose.auth.yml up -d --build
docker compose -f api/docker-compose.yml up -d --build
docker compose -f streamlit/docker-compose.yml up -d --build
```

No Airflow, habilite e dispare `airquality_pipeline`. Pelo terminal, com o serviço disponível:

```bash
docker exec airquality-airflow airflow dags unpause airquality_pipeline
docker exec airquality-airflow airflow dags trigger airquality_pipeline
```

Acompanhe as tarefas **criar_topico → ingerir_dados → processar_lakehouse → validar_saida → carregar_mongodb**. Uma nova execução cria novas versões Delta. Durante uma reexecução de uma carga já concluída, o Spark reutiliza o manifesto do mesmo tópico. Para revalidar ou repetir a publicação dessa execução, selecione apenas `validar_saida` e `carregar_mongodb` no Airflow.

## Como a publicação funciona

Cada gravação Delta inclui o identificador da tentativa. O Spark relê a versão que acabou de gravar. Quando as cinco gravações e suas conferências terminam, ele publica `lakehouse/_execucoes/<topico>.json` no MinIO. O manifesto contém a versão e a contagem de cada tabela. Uma execução interrompida pode deixar versões individuais consultáveis no histórico. O carregador só aceita o conjunto completo identificado no manifesto.

O carregador abre cada versão pelo log Delta, confere a tentativa de origem e verifica a reconciliação entre as três camadas. Na Gold, valida os tipos, as chaves analíticas e os valores. Um dia pode ter uma média nula quando a variável não tem observações válidas. Cada alerta precisa exceder o P95 registrado. As datas diárias são armazenadas como BSON Date à meia-noite UTC.

A carga passa primeiro por `airquality_delta_teste`. Ela compara os documentos lidos de volta do MongoDB com o Delta, campo a campo, incluindo os tipos BSON. Só então prepara a publicação em `airquality`. Uma troca de coleção com `renameCollection` publica o conjunto validado no MongoDB standalone. As consultas continuam usando os nomes `indicadores`, `qualidade` e `alertas` como views de leitura. A view `lakehouse_origem` informa o tópico, a tentativa e as versões em uso. Os índices da coleção subjacente cobrem dia, poluente e horário.

Na primeira migração, o carregador também compara os documentos legados e guarda as coleções originais com o sufixo `_pre_delta`. Se os valores ou tipos divergirem, a carga principal para antes da troca. Confira as contagens por coleção no log e investigue, por exemplo, o fuso da antiga sessão Spark. O operador pode autorizar uma diferença conhecida com a opção `--aceitar-diferencas-legado` na ação `publicar`, usando o tópico exato da execução revisada.

Para conferir manualmente uma execução cujo manifesto já existe, exporte `KAFKA_TOPIC` com o nome exibido no log daquela execução:

```bash
docker run --rm --network mybridge -e KAFKA_TOPIC -e MINIO_ACCESS_KEY -e MINIO_SECRET_KEY airquality-mongo-delta validar
docker run --rm --network mybridge -e KAFKA_TOPIC -e MINIO_ACCESS_KEY -e MINIO_SECRET_KEY airquality-mongo-delta teste
docker exec airquality-mongodb mongosh airquality --quiet --eval 'db.lakehouse_origem.findOne({}, {_id:0})'
```

Para recuperação, o processamento Parquet e `mongodb/carregar_dados.py` continuam disponíveis. O carregador legado exige coleções graváveis. Para voltar a ele, pause a DAG e restaure o backup anterior em um banco separado para conferência. Na instalação migrada, preserve `lakehouse_snapshot` e os backups, remova somente as três views analíticas verificadas e devolva às coleções `*_pre_delta` seus nomes originais antes de usar o carregador antigo. O código da DAG anterior está no commit `e31ea3a`.

## Consultar e demonstrar o Time Travel

| Serviço | Endereço local |
| --- | --- |
| Dashboard e página Lakehouse | http://localhost:8501 |
| Swagger da FastAPI | http://localhost:8000/docs |
| Airflow | http://localhost:8080 |
| Console do MinIO na instalação de referência | http://localhost:9001 |

| Rota de leitura | Resultado |
| --- | --- |
| `/lakehouse/tabelas` | Camada, versão atual e contagem de cada tabela |
| `/lakehouse/tabelas/{tabela}/historico` | Gravações em UTC, operação, parâmetros e métricas. Aceita `limite` e `offset` |
| `/lakehouse/tabelas/{tabela}/versoes/{versao}` | Registros da versão, busca literal e paginação |
| `/lakehouse/tabelas/{tabela}/versoes/{versao}/csv` | Todos os registros que atendem aos filtros |
| `/lakehouse/tabelas/{tabela}/comparar?origem=0&destino=1` | Contagens, diferença em registros, módulo da diferença, variação percentual e distribuição dos alertas |

A prévia e o CSV aceitam `busca`. Em alertas, aceitam também `poluente` com `co`, `no2`, `nox` ou `benzeno`. A paginação aceita até 1.000 registros por consulta. Os campos binários da Bronze são apresentados em Base64 e o JSON original fica disponível na mesma linha. O leitor usa delta-rs e PyArrow e dispensa sessões Spark na navegação.

Na página **Lakehouse**, escolha **alertas**, selecione as versões de origem e destino e confira o gráfico por poluente. A prévia tem seu próprio seletor de versão. A busca e o filtro valem também para o CSV completo. Na instalação original, a comparação esperada pelo histórico registrado no projeto é de 1.046 para 1.400 alertas. Selecione as versões efetivamente exibidas pelo seu MinIO.

Após uma execução completa, valide o serviço local com `python -m unittest discover -s tests -v`. Para outro endereço, defina `AIRQUALITY_API_URL`.

**Capturas para a entrega**

- DAG concluída com as cinco tarefas e log de `carregar_mongodb` mostrando as conferências nos dois bancos.
- Página Lakehouse com as contagens das camadas, o histórico da tabela de alertas e a comparação entre v0 e v1 no MinIO original.
- Prévia histórica com um poluente selecionado, a quantidade filtrada e o botão de CSV.
- Swagger com uma comparação executada e MongoDB com as versões em `lakehouse_origem`.

## Validação reproduzida no Cloud

O CSV completo da referência produziu 6.941 registros Bronze, 6.941 medições Silver, 341 indicadores diários, um relatório de qualidade e 1.400 alertas. Foram 343 de CO, 352 de NO₂, 351 de benzeno e 354 de NOx. As cinco tarefas executaram via `dag.test()` no Airflow 2.10.5, com DockerOperator, ZooKeeper, dois brokers Kafka, MinIO, Spark 3.5.3, Delta 3.3.2 e MongoDB 7. Os contêineres de teste usaram os runtimes montados do laboratório para caber no disco do Cloud. [CSV de referência](https://github.com/klaytoncastro/idp-bigdata/blob/2828b3282fb6499937718c11cbc143783373669c/pipeline/airquality.csv)

A comparação BSON de indicadores, qualidade e alertas entre o processamento Parquet e o Delta coincidiu em todos os documentos quando ambos usaram UTC. O teste também detectou a diferença de timestamps quando o Spark legado usou o fuso local. Foram exercitados o bloqueio de manifesto misto, a ausência de manifesto, a interrupção da primeira migração por divergência, a preservação do backup e a repetição da publicação.

No MinIO isolado, a primeira carga usou 48 linhas reais do CSV e gerou oito alertas. A segunda usou o CSV completo e gerou 1.400. A API e o dashboard consultaram ambas as versões após novas gravações. O teste em Chromium abriu as seis páginas, comparou versões e conferiu a paginação, a busca e o CSV filtrado. O exemplo de 1.046 alertas na v0 pertence ao histórico da instalação original.
