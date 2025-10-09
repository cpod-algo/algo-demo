import prefect

from main import task_xxx_main, top_words_main

# need a process of `prefect server start` to run
if __name__ == "__main__":
    # run by CLI:
    # > prefect deployment run "$flow_name/$deployment_name" -p param1=value1 --watch
    prefect.serve(
        top_words_main.to_deployment(name="main"),
        # maybe multiple flows
        task_xxx_main.to_deployment(name="main"),
    )
