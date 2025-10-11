# 使用 Prefect 库的算法框架演示

# 开发指南

## Git 文件规范

1. 添加 `.gitignore` 
   1. [参考Github官方样例](https://github.com/github/gitignore)
   2. 忽略算法的输入输出文件
   3. 忽略过大的AI模型数据（后续看情况采用网盘或者LFS）
2. 添加 `Readme.md` 介绍当前算法
   1. 记录全新设备下调试运行所需的步骤（运行环境、配置文件、数据文件、运行的命令等）
   2. 记录算法所需的输入和预期的输出，有哪些文件，分别什么格式
   3. 记录算法运行所需的大致配置和运行时长
   
## 支持 Docker 打包

1. 编写 `.dockerignore` 参考 `.gitignore` 
2. 编写 `Dockerfile`，使得算法主函数可以在Docker里正常运行
   1. 指定 `python` 版本，尽量采用 3.11
   2. 指定 `python` 库依赖版本 `requirements.txt`
   3. 安装其他可能的系统软件包依赖


## 接入 Prefect 任务调度
 
1. 编写算法主函数，添加 `@prefect.flow(name="xxx")` 注解（函数参数支持简单值或Pydantic对象）
2. 将关键步骤拆分为函数，添加 `@prefect.task` 注解
3. 编写主代码块 `if __name__ == "__main__"` 来执行算法测试
    ```python
    from prefect.testing.utilities import prefect_test_harness
    with prefect_test_harness():
      top_words_main("./data", topk=10)
    ```
4. 编写 serve.py 来部署算法为Prefect服务
    ```python
    from xxx import some_algo_flow
    prefect.serve(some_algo_flow.to_deployment(name="main"))
    ```

## Prefect概述

Prefect的顶级调度元素是flow，flow的运行可以嵌套包含task或flow；

【部分官方文档教程】
- [flow是什么](https://docs.prefect.io/v3/concepts/flows)
- [task是什么](https://docs.prefect.io/v3/concepts/tasks)
- [装饰器参数](https://docs.prefect.io/v3/how-to-guides/workflows/write-and-run#configure-flows-and-tasks)


经过 `@prefect.task` 装饰的函数 `some_task`，具有两种运行方式：
- `return_value = some_task()` 相当于直接同步执行被wrap的原始函数
- `task_handle = some_task.submit()` [异步创建任务](https://docs.prefect.io/v3/how-to-guides/workflows/run-work-concurrently)，但不等待结束
  通过 `task_handle = some_task.submit(); result_value = task_handle.result() ` 获取原始的函数返回值

为了避免prefect调度导致程序逻辑出现异常，推荐的flow函数流程是 —— 所有关键步骤（子算法）都采用task，每个task仅基于函数入参作为算法输入，并通过函数返回算法输出；task应当作为一个纯函数，避免修改其他全局状态。


## 开发注意事项

- 对于需要长时间运行的循环任务，参考 `utils.prefect_iter` 实现Prefect进度监控，
  或者通过 异步调度 + [并发度限制](https://docs.prefect.io/v3/how-to-guides/workflows/tag-based-concurrency-limits) 来控制运行状态 (如果任务数量不多)
- task和flow都必须是python模块的顶级函数，不可以是类的成员方法
- 外部触发时，每个flow在不同进程运行，flow多次运行之间不应该存在关联
- 异步调度下，task可能在线程运行，无依赖关系的task之间可能存在并行冲突，必要时考虑共享资源加锁
- 妥善处理输入数据的无效值情况，妥善处理默认行为或抛出维护人员可理解的异常内容

# 如何运行

- **安装依赖** `pip install -r requirements.txt`
- **配置Prefect环境变量** `prefect config set PREFECT_SERVER_ANALYTICS_ENABLED=False PREFECT_API_URL=http://127.0.0.1:4200/api PREFECT_WORKER_QUERY_SECONDS=1 PREFECT_API_REQUEST_TIMEOUT=5 PREFECT_CLIENT_MAX_RETRIES=0`
- **[可选] 重置状态** 调试出错后重置 prefect 任务队列，避免任务失败重试 `prefect server database reset`

> 下面给出三种运行方式

## Case-1 直接运行 flow 函数（用于调试）

`python main.py`

> ⚠️ 如果需要脱离Prefect的依赖管理和调度系统，需要手动注释所有prefect函数装饰器

## Case-2 部署为本地Prefect服务进程

> ⚠️ 进程2和3依赖prefect server的正常运行；否则会卡死或者报错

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
    docker run --rm --network=host -e PREFECT_WORKER_QUERY_SECONDS=1 -e PREFECT_API_URL=http://127.0.0.1:4200/api -v $PWD/data:/app/data task_topk
    ```
- **进程3** 触发flow执行
  ```sh
  prefect deployment run top_words/main --watch -p data_dir=/app/data -p topk=10
  ```