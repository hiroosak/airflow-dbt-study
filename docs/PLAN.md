以下は、Mac ローカルで Airflow + Cosmos + dbt + OpenLineage + Marquez を試す最小構成です。

目的はこうです。

Airflow で dbt を実行する
dbt モデルを Cosmos で Airflow タスクとして展開する
OpenLineage event を Marquez に送る
Marquez UI で lineage を確認する

Airflow 2.7 以降では、旧 openlineage-airflow ではなく apache-airflow-providers-openlineage を使うのが現在の推奨です。旧パッケージは PyPI 上でも「no longer maintained」と明記されています。 ￼
また、Cosmos は dbt の model / seed / test を Airflow task として扱えるため、Airflow から dbt を動かす標準的な選択肢です。 ￼
OpenLineage のローカル検証 backend としては Marquez が公式 quickstart でも使われています。 ￼

⸻

1. ディレクトリ構成

まず、こういう構成にします。

mkdir airflow-dbt-lineage-local
cd airflow-dbt-lineage-local
mkdir -p dags dbt logs plugins
touch docker-compose.yml Dockerfile requirements.txt

完成形はこうです。

airflow-dbt-lineage-local/
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── dags/
│   └── dbt_cosmos_duckdb_dag.py
├── dbt/
│   └── demo_dbt/
│       ├── dbt_project.yml
│       ├── profiles.yml
│       ├── seeds/
│       │   └── raw_orders.csv
│       └── models/
│           ├── stg_orders.sql
│           └── mart_daily_orders.sql
├── logs/
└── plugins/

⸻

2. docker-compose.yml

まずこれを置いてください。

version: "3.8"
x-airflow-common: &airflow-common
  build: .
  environment: &airflow-common-env
    AIRFLOW__CORE__EXECUTOR: LocalExecutor
    AIRFLOW__CORE__LOAD_EXAMPLES: "false"
    AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: "false"
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@airflow-postgres/airflow
    AIRFLOW__API__AUTH_BACKENDS: airflow.api.auth.backend.basic_auth
    AIRFLOW__WEBSERVER__SECRET_KEY: local_dev_secret_key
    # OpenLineage Provider 設定
    # Marquez の OpenLineage endpoint は通常 /api/v1/lineage
    AIRFLOW__OPENLINEAGE__TRANSPORT: '{"type": "http", "url": "http://marquez-api:5000/api/v1/lineage"}'
    AIRFLOW__OPENLINEAGE__NAMESPACE: "local-airflow"
    AIRFLOW__OPENLINEAGE__DISABLED: "false"
    # dbt / Cosmos 用
    DBT_PROFILES_DIR: /opt/airflow/dbt/demo_dbt
    # ローカル検証なので source code facet は邪魔なら無効化
    AIRFLOW__OPENLINEAGE__DISABLE_SOURCE_CODE: "true"
  volumes:
    - ./dags:/opt/airflow/dags
    - ./dbt:/opt/airflow/dbt
    - ./logs:/opt/airflow/logs
    - ./plugins:/opt/airflow/plugins
  user: "${AIRFLOW_UID:-50000}:0"
  depends_on:
    airflow-postgres:
      condition: service_healthy
    marquez-api:
      condition: service_started
services:
  airflow-postgres:
    image: postgres:15
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow
    ports:
      - "5433:5432"
    healthcheck:
      test: ["CMD", "pg_isready", "-U", "airflow"]
      interval: 5s
      retries: 10
    volumes:
      - airflow-postgres-db-volume:/var/lib/postgresql/data
  airflow-init:
    <<: *airflow-common
    entrypoint: /bin/bash
    command:
      - -c
      - |
        airflow db migrate
        airflow users create \
          --username airflow \
          --firstname local \
          --lastname admin \
          --role Admin \
          --email airflow@example.com \
          --password airflow || true
    restart: "no"
  airflow-webserver:
    <<: *airflow-common
    command: webserver
    ports:
      - "8080:8080"
    depends_on:
      airflow-init:
        condition: service_completed_successfully
    restart: always
  airflow-scheduler:
    <<: *airflow-common
    command: scheduler
    depends_on:
      airflow-init:
        condition: service_completed_successfully
    restart: always
  marquez-postgres:
    image: postgres:14
    environment:
      POSTGRES_USER: marquez
      POSTGRES_PASSWORD: marquez
      POSTGRES_DB: marquez
    ports:
      - "5434:5432"
    healthcheck:
      test: ["CMD", "pg_isready", "-U", "marquez"]
      interval: 5s
      retries: 10
    volumes:
      - marquez-postgres-db-volume:/var/lib/postgresql/data
  marquez-api:
    image: marquezproject/marquez:latest
    environment:
      MARQUEZ_PORT: 5000
      MARQUEZ_ADMIN_PORT: 5001
      POSTGRES_HOST: marquez-postgres
      POSTGRES_PORT: 5432
      POSTGRES_DB: marquez
      POSTGRES_USER: marquez
      POSTGRES_PASSWORD: marquez
    ports:
      - "5000:5000"
      - "5001:5001"
    depends_on:
      marquez-postgres:
        condition: service_healthy
  marquez-web:
    image: marquezproject/marquez-web:latest
    environment:
      MARQUEZ_HOST: marquez-api
      MARQUEZ_PORT: 5000
      WEB_PORT: 3000
    ports:
      - "3000:3000"
    depends_on:
      - marquez-api
volumes:
  airflow-postgres-db-volume:
  marquez-postgres-db-volume:

Airflow の OpenLineage Provider は、AIRFLOW__OPENLINEAGE__TRANSPORT に JSON 形式で HTTP transport を指定できます。公式ドキュメントでも [openlineage] transport または環境変数で transport / namespace を設定する形が示されています。 ￼

⸻

3. Dockerfile

FROM apache/airflow:2.11.0-python3.11
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

Airflow 2.11 にしている理由は、現在の OpenLineage Provider が Airflow >=2.11.0 を要求するバージョンになっているためです。PyPI の apache-airflow-providers-openlineage 2.16.0 では Airflow >=2.11.0 が requirement とされています。 ￼

⸻

4. requirements.txt

astronomer-cosmos[dbt-duckdb,openlineage]
dbt-duckdb
apache-airflow-providers-openlineage
openlineage-python
openlineage-integration-common

Cosmos は dbt Core project を Airflow DAG / TaskGroup として扱うためのライブラリで、PyPI でも dbt を Airflow connection と統合し、Airflow から dbt を実行する用途が説明されています。 ￼

⸻

5. dbt project を作る

mkdir -p dbt/demo_dbt/models dbt/demo_dbt/seeds

dbt/demo_dbt/dbt_project.yml

name: demo_dbt
version: "1.0.0"
config-version: 2
profile: demo_dbt
model-paths: ["models"]
seed-paths: ["seeds"]
models:
  demo_dbt:
    +materialized: table

dbt/demo_dbt/profiles.yml

demo_dbt:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: /opt/airflow/dbt/demo_dbt/demo.duckdb
      threads: 4

dbt/demo_dbt/seeds/raw_orders.csv

order_id,customer_id,order_date,amount
1,101,2026-05-01,1200
2,102,2026-05-01,800
3,101,2026-05-02,1500
4,103,2026-05-02,2400
5,104,2026-05-03,700

dbt/demo_dbt/models/stg_orders.sql

select
    order_id,
    customer_id,
    cast(order_date as date) as order_date,
    amount
from {{ ref('raw_orders') }}

dbt/demo_dbt/models/mart_daily_orders.sql

select
    order_date,
    count(*) as order_count,
    sum(amount) as total_amount
from {{ ref('stg_orders') }}
group by 1

⸻

6. Airflow DAG を作る

dags/dbt_cosmos_duckdb_dag.py を作ります。

from __future__ import annotations
from pendulum import datetime
from airflow import DAG
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.constants import ExecutionMode
DBT_PROJECT_PATH = "/opt/airflow/dbt/demo_dbt"
DBT_PROFILES_DIR = "/opt/airflow/dbt/demo_dbt"
with DAG(
    dag_id="dbt_cosmos_duckdb_lineage",
    start_date=datetime(2026, 5, 1),
    schedule=None,
    catchup=False,
    tags=["dbt", "cosmos", "openlineage", "duckdb"],
) as dag:
    dbt_tasks = DbtTaskGroup(
        group_id="dbt",
        project_config=ProjectConfig(
            dbt_project_path=DBT_PROJECT_PATH,
        ),
        profile_config=ProfileConfig(
            profile_name="demo_dbt",
            target_name="dev",
            profiles_yml_filepath=f"{DBT_PROFILES_DIR}/profiles.yml",
        ),
        execution_config=ExecutionConfig(
            execution_mode=ExecutionMode.LOCAL,
        ),
        operator_args={
            "install_deps": False,
        },
    )

この DAG を使うと、dbt の seed / model が Airflow の task として展開されます。

⸻

7. 起動

Mac の場合、まず AIRFLOW_UID を設定します。

echo "AIRFLOW_UID=$(id -u)" > .env

ビルドして起動します。

docker compose up --build

初回は少し時間がかかります。

起動後、以下にアクセスします。

Airflow UI
http://localhost:8080
username: airflow
password: airflow
Marquez UI
http://localhost:3000

⸻

8. DAG を実行する

Airflow UI で以下の DAG を探します。

dbt_cosmos_duckdb_lineage

手動実行します。

または CLI から実行するなら、

docker compose exec airflow-scheduler airflow dags trigger dbt_cosmos_duckdb_lineage

⸻

9. 確認ポイント

Airflow 側

Airflow の Graph / Grid で、dbt model が task として見えるはずです。

期待する見え方は概ねこうです。

dbt.raw_orders
  ↓
dbt.stg_orders
  ↓
dbt.mart_daily_orders

Cosmos を使う意味はここです。BashOperator で dbt run だけを実行すると Airflow 上では 1 task ですが、Cosmos では dbt の model 単位に分解されます。

Marquez 側

Marquez UI では、OpenLineage event が届いていれば namespace に local-airflow が出ます。

見るべきものは以下です。

Namespace: local-airflow
Job: dbt_cosmos_duckdb_lineage.*
Dataset: duckdb table
Run: Airflow task run

Marquez は OpenLineage event を受け取り、job / dataset / run の関係を表示する backend です。OpenLineage 公式の Airflow quickstart でも、Airflow から Marquez に event を送り、Marquez で lineage を確認する流れになっています。 ￼

⸻

10. 動かないときの確認

Airflow コンテナ内で dbt が使えるか

docker compose exec airflow-scheduler bash

中で、

cd /opt/airflow/dbt/demo_dbt
dbt debug --profiles-dir .
dbt seed --profiles-dir .
dbt run --profiles-dir .

これが通れば dbt 側は問題ありません。

OpenLineage Provider が入っているか

docker compose exec airflow-scheduler pip show apache-airflow-providers-openlineage

Marquez API に到達できるか

docker compose exec airflow-scheduler bash -lc \
  'python - <<PY
import urllib.request
print(urllib.request.urlopen("http://marquez-api:5000").status)
PY'

OpenLineage 設定が Airflow に入っているか

docker compose exec airflow-scheduler airflow config get-value openlineage transport
docker compose exec airflow-scheduler airflow config get-value openlineage namespace

期待値はこうです。

{"type": "http", "url": "http://marquez-api:5000/api/v1/lineage"}
local-airflow

⸻

11. dbt-ol も試したい場合

Cosmos ではなく、dbt-ol で dbt artifact から直接 OpenLineage event を送る検証もできます。

requirements.txt に追加します。

openlineage-dbt

そしてコンテナ内で、

docker compose exec airflow-scheduler bash
cd /opt/airflow/dbt/demo_dbt
export OPENLINEAGE_URL=http://marquez-api:5000/api/v1/lineage
export OPENLINEAGE_NAMESPACE=local-dbt-ol
dbt-ol seed --profiles-dir .
dbt-ol run --profiles-dir .

OpenLineage の dbt integration は、dbt 実行で生成される manifest.json、run_results.json、必要に応じて catalog.json を使って lineage event を生成します。 ￼

ただし、これは Airflow task を dbt model ごとに分解するものではありません。Airflow の見やすさを優先するなら Cosmos、dbt artifact 由来の lineage event を直接試したいなら dbt-ol、という使い分けです。

⸻

12. この構成の限界

このローカル構成は検証にはかなり良いですが、本番相当ではありません。

特に以下は検証用です。

DuckDB を使っている
Marquez DB を Docker volume に置いている
Airflow user/password が固定
executor が LocalExecutor
dbt artifact の保存戦略がない
column-level lineage までは期待しすぎない

次に本番寄りへ進めるなら、順番はこうです。

1. DuckDB → BigQuery / Snowflake に変更
2. Marquez → DataHub / OpenMetadata / Atlan などを検討
3. dbt artifacts を GCS / S3 に保存
4. Airflow task log と OpenLineage event の突合を確認
5. dbt docs / catalog.json / schema.yml の column description を整備

まず Mac ローカルで見るべき到達点は、Airflow 上で dbt model が task として見えることと、Marquez に job / dataset / run が出ることです。そこまで確認できれば、Cloud Composer + BigQuery に置き換える理解はかなり進みます。