# 使用 Prefect 库的算法框架演示

# 开发指南

1. 编写算法主函数，添加 `@prefect.flow(name="xxx")` 注解（函数参数支持简单值或Pydantic对象）
2. 将关键步骤拆分为函数，添加 `@prefect.task` 注解
3. 编写主代码块 `if __name__ == "__main__"` 来执行算法测试
    ```python
    from prefect.testing.utilities import prefect_test_harness
    with prefect_test_harness():
      top_words_main("./data", topk=10)
    ```
1. 编写 serve.py 来部署算法为Prefect服务
    ```python
    from xxx import some_algo_flow
    prefect.serve(some_algo_flow.to_deployment(name="main"))
    ```

# 如何运行

- **安装依赖** `pip install -r requirements.txt`
- **配置Prefect环境变量** `prefect config set PREFECT_SERVER_ANALYTICS_ENABLED=False PREFECT_API_URL=http://127.0.0.1:4200/api PREFECT_WORKER_QUERY_SECONDS=1 PREFECT_API_REQUEST_TIMEOUT=5 PREFECT_CLIENT_MAX_RETRIES=0`
- **[可选] 重置状态** 调试出错后重置 prefect 任务队列，避免任务失败重试 `prefect server database reset`

> 下面给出三种运行方式

## Case-1 直接运行 flow 函数（用于调试）

`python main.py`

## Case-2 部署为本地Prefect服务进程

- **进程1** 启动 prefect 服务器 `prefect server start --port 4200`
- **进程2** 启动算法服务 `python serve.py`
- **进程3** 触发flow执行
  ```shell
  prefect deployment run top_words/main --watch -p data_dir=./data -p topk=10
  ```

## Case-3 部署为Docker容器内Prefect服务

- **进程1** 启动 prefect 服务器 `prefect server start --port 4200`

- **进程2** 
  构建 Docker 容器 `docker build . -t task_topk`
  运行 Docker 容器
    ```shell
    docker run --rm --network=host -e PREFECT_WORKER_QUERY_SECONDS=1 -e PREFECT_API_URL=http://127.0.0.1:4200/api task_topk
    ```
- **进程3** 触发flow执行
  ```sh
  prefect deployment run top_words/main --watch -p data_dir=./data -p topk=10
  ```