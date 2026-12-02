# AirQuality Analytics — atualização V3

Atualização apenas do Streamlit. Requer a instalação existente, rede `mybridge`, contêiner `airquality-mongodb` e coleções `airquality.indicadores`, `alertas`, `qualidade`. Não é o ZIP final do projeto.

## Instalação local

Com o ZIP na pasta Downloads, estando no diretório do projeto:

```bash
cd ~/AirQuality-Analytics
bash -c 'cp -a streamlit "$HOME/airquality-streamlit-backup-$(date +%Y%m%d-%H%M%S)"'
python -m zipfile -e ~/Downloads/AirQuality_V3.zip .
python -m py_compile streamlit/app.py streamlit/analytics.py
docker compose -f streamlit/docker-compose.yml up -d --build
```

Abra http://localhost:8501. Caso a compilação falhe, não faça o rebuild; confira a mensagem. Caso precise reverter, copie os arquivos originais da pasta de backup para `streamlit/`, restaure a configuração original e reconstrua somente esse serviço. Não remova volumes Docker.

## Monitoramento do Airflow (segunda etapa)

A página consulta `/health` quando o Airflow está acessível pela rede Docker. A leitura de execuções e tarefas usa a API REST v1 autenticada (Airflow 2.x), e ficará como não configurada até que haja credenciais. A aplicação não usa o socket Docker nem dispara DAGs. Não use autenticação anônima.

1. Confirme versão e backend, sem revelar senhas:

```bash
docker exec airquality-airflow airflow version
docker exec airquality-airflow airflow config get-value api auth_backends
docker inspect airquality-airflow --format '{{json .NetworkSettings.Networks}}'
```

Se `mybridge` não estiver presente, conecte o contêiner a ela (`docker network connect mybridge airquality-airflow`) e registre a rede na configuração Compose existente para persistir ao recriar. Se já estiver presente, não faça nada.

2. Para Airflow 2.x com FAB, o backend de autenticação básica precisa estar habilitado junto ao backend de sessão. A configuração usual é `AIRFLOW__API__AUTH_BACKENDS=airflow.api.auth.backend.session,airflow.api.auth.backend.basic_auth` (confirme os caminhos compatíveis com a versão). Insira no `environment` do serviço Airflow no Compose existente, **sem apagar as variáveis antigas**. A aplicação dessa alteração pode recriar/reiniciar o Airflow; valide antes os volumes, a persistência do SQLite e o problema anterior de PID. Não execute `down -v`. Se a autenticação básica já estiver habilitada, pule esta alteração. Acompanhe com o assistente antes de alterar o Compose do Airflow.

3. Crie um usuário de leitura (`Viewer`) pelo Airflow (Admin > Users), com senha exclusiva. Em `streamlit/.env.monitor`, preencha `AIRFLOW_USER` e `AIRFLOW_PASSWORD`. Use o exemplo `.env.monitor.example` como referência. Restrinja as permissões (`chmod 600 streamlit/.env.monitor`), não envie esse arquivo no ZIP final, e não exponha a API fora da rede privada. Basic auth em HTTP local é apenas para este laboratório; em produção use TLS.

4. Recrie somente Streamlit para carregar as credenciais: `docker compose -f streamlit/docker-compose.yml up -d --force-recreate`. Abra a página Monitoramento, clique Atualizar dados e confira os estados reais. Se houver erro HTTP 401/403, revise backend e permissões. Não declare integração da DAG validada antes desse teste.

## Verificações

- Abra as cinco páginas; veja se a tela de temperatura renderiza sem WebGL.
- Em Análise ambiental, escolha 30 dias e use Anterior/Próximo, barra e restauração do Plotly. O eixo Y é fixo durante o deslocamento para evitar zoom vertical acidental.
- Pesquise por `2004-05-25` ou `25/05/2004` na tabela; pressione Enter para aplicar a busca. Apenas resultados correspondentes permanecem, e o CSV contém apenas eles.
- Em Alertas, altere poluentes e faixa horária. O gráfico de desvios usa a média das contagens selecionadas; o excesso relativo compara cada evento ao próprio P95, não a um limite legal.
- Em Qualidade, a cobertura é do intervalo escolhido, e o relatório de processamento é global. Os dias sem registros não são interpolados. As médias são médias dos indicadores diários, não ponderadas.
- As unidades de concentração não são presumidas: confirme o cabeçalho/dicionário do CSV antes de rotulá-las. Temperatura e umidade seguem as unidades já usadas no projeto. O painel não inclui séries diárias de benzeno porque a coleção de indicadores não as possui.
- Monitoramento: confirme acesso ao health e à API. O estado dos outros serviços não é inferido como saudável.

## Referências técnicas
- https://plotly.com/python/time-series/
- https://airflow.apache.org/docs/apache-airflow/2.10.4/stable-rest-api-ref.html
- https://airflow.apache.org/docs/apache-airflow/2.10.2/configurations-ref.html
