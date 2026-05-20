# airflow-dbt-study

Airflow上で、dbt buildを実行するサンプル。ローカルでの実行で確認。
DBは DuckDB を利用しています。

# 起動

```bash
docker compose up -d
```

# 環境

* **Airflow Web** : localhost:8080
* **Marquez Web** : localhost:3000
* **Marquez API** : compose 内では http://marquez-api:5000
* **Marquez API のホスト公開** : localhost:5002