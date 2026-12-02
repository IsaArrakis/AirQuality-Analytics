# Inicialização do Airflow

O serviço usa Airflow 2.10.5 com SQLite e SequentialExecutor. O comando de inicialização executa a migração de metadados, inicia scheduler e webserver em primeiro plano e acompanha os dois processos.

Cada inicialização cria um diretório exclusivo em `/tmp` para os arquivos PID. Assim, arquivos PID deixados por uma interrupção anterior no volume persistente deixam de interferir na partida. O supervisor encaminha sinais de parada aos processos e encerra o contêiner se o scheduler ou o webserver terminar. A política `restart: unless-stopped` permite recuperar essa falha automaticamente.

A verificação de saúde consulta `/health` e exige os estados `healthy` do banco e do scheduler. O HTTP 200 sozinho pode acompanhar um scheduler indisponível. O Docker marca o contêiner como `unhealthy` quando a verificação falha repetidamente. A política de reinício atua quando o processo termina.

## Aplicar na instalação existente

Na raiz do projeto, carregue as credenciais MinIO já usadas pela instalação e `DOCKER_GID`, conforme o guia `LAKEHOUSE.md`. Use o mesmo nome de projeto Compose da instalação atual para reutilizar o volume correto.

Antes da atualização, confira o volume montado e registre seu nome.

```bash
docker inspect airquality-airflow --format '{{range .Mounts}}{{println .Destination .Name}}{{end}}'
```

Pare apenas o Airflow e faça uma cópia do volume enquanto o SQLite está parado. O comando de backup assume a montagem já existente em `/opt/airflow`.

```bash
docker compose -f airflow/docker-compose.yml -f airflow/docker-compose.auth.yml stop airflow
mkdir -p ../backups-airquality
(umask 077 && docker cp airquality-airflow:/opt/airflow - > "../backups-airquality/airflow-$(date +%Y%m%d-%H%M%S).tar")
docker compose -f airflow/docker-compose.yml -f airflow/docker-compose.auth.yml up -d --build airflow
docker inspect airquality-airflow --format '{{.State.Health.Status}}'
```

Antes da migração, o supervisor também cria um backup SQLite online no próprio volume, em `backups/airflow-antes-2.10.5.sqlite`. Ele mantém uma cópia por versão do Airflow. O backup online inclui transações já confirmadas que estejam no WAL. Os backups contêm metadados privados e precisam permanecer em armazenamento restrito.

A instalação existente usa seus usuários e configuração persistentes. O supervisor não gera usuários nem imprime senhas de acesso. Em uma instalação nova, crie o administrador explicitamente pela CLI ou pelo procedimento de provisionamento escolhido.

## Conferir a reinicialização

A inicialização pode levar até dois minutos. Aguarde `healthy`, confira o login e o histórico no endereço http://localhost:8080, depois reinicie o serviço.

```bash
docker compose -f airflow/docker-compose.yml -f airflow/docker-compose.auth.yml restart airflow
docker inspect airquality-airflow --format '{{.State.Health.Status}}'
```

Confira novamente o usuário Viewer, o histórico de execuções e a página Monitoramento no Streamlit.

O ambiente Cloud usa uma cópia isolada do SQLite para testar a partida com arquivos PID residuais, reinicializações do contêiner e recuperação após falha do scheduler. A aplicação no computador Arch depende da atualização da imagem local.

## Resultado do teste de recuperação

No laboratório Cloud, o webserver Gunicorn e o scheduler reais do Airflow 2.10.5 passaram por duas reinicializações de contêiner com arquivos PID residuais no diretório persistente. A comparação dos registros das tabelas de usuários, papéis dos usuários, execuções, instâncias de tarefas, conexões e variáveis coincidiu antes e depois. O backup SQLite passou por `PRAGMA integrity_check`.

O teste usou uma imagem leve de laboratório com o ambiente Python montado para caber no disco disponível. O Dockerfile de produção mantém a base oficial Airflow 2.10.5 com Python 3.11. A conferência na instalação Arch deve ser feita após o rebuild local.

Ao encerrar o scheduler com SIGKILL, o supervisor terminou com falha, o contador de reinicializações do Docker aumentou e o serviço voltou a `healthy`. As mesmas tabelas do banco foram conferidas novamente após a recuperação.
