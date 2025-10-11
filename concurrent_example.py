from re import S
from time import sleep
import prefect
from prefect.futures import wait

a = 0
b = 0

@prefect.task
def add_a(t, d=None):
    print(f"add_a: t={t}, d={d}")
    sleep(t)
    global a
    a += 1
    print(f"a={a}")

@prefect.task
def add_b(t, d=None):
    print(f"add_b: t={t}, d={d}")
    sleep(t)
    global b
    b += 1
    print(f"b={b}")

"NOTE: 好像没找到特别好的方法可以在带有多控制流并行的环境下直接传参；只能全局变量好像"

@prefect.flow
def test():
    a1 = add_a.submit(2)
    b1 = add_b.submit(1)
    a2 = add_a.submit(1, a1, wait_for=[a1])
    b2 = add_b.submit(4, b1, wait_for=[b1])
    a3 = add_a.submit(3, wait_for=[a2])
    b3 = add_b.submit(1, wait_for=[b2])
    wait([a3, b3])
    print(f"final: a={a}, b={b}")


test()
