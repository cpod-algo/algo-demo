# Prefect调度版本的task2

# Developing Guide

1. Write a main algo funtion annotated with `@prefect.flow(name="xxx")`
2. Split key steps into functions annotated with `@prefect.task` 
3. Write serve.py to serve algo

# How to run

- **setup** `pip install -r requirements.txt`
- **setup** `prefect config set PREFECT_SERVER_ANALYTICS_ENABLED=False PREFECT_API_URL=http://127.0.0.1:4200/api PREFECT_WORKER_QUERY_SECONDS=1 PREFECT_API_REQUEST_TIMEOUT=5 PREFECT_CLIENT_MAX_RETRIES=0`
- **(optional)** Reset prefect server history `prefect server database reset`
- **proc1** Start a prefect server `prefect server start --port 4200`
  > otherwise, all step below will FAIL

## Run Test Func

- **proc2** `python main.py`

## Trigger by Prefect Locally

- **proc2** `python serve.py`
- **proc3** schedule the flow 
  ```shell
  prefect deployment run top_words/main --watch -p data_dir=./data -p topk=10
  ```

## Trigger by Prefect in Docker

- **build** `docker build . -t task_topk`
- **proc2** Run Docker Container
  ```shell
  docker run --rm --network=host -e PREFECT_WORKER_QUERY_SECONDS=1 -e PREFECT_API_URL=http://127.0.0.1:4200/api task_topk
  ```
- **proc3** schedule the flow 
  ```sh
  prefect deployment run top_words/main --watch -p data_dir=./data -p topk=10
  ```