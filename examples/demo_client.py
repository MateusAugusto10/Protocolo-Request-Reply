"""Cliente de demonstração.

Uso: python -m examples.demo_client [--host 127.0.0.1] [--port 9000] [--drop 0.0] [--ack] COMANDO [args]
Comandos: echo TEXTO | add A B | inc | counter | sleep SEGUNDOS | oneway TEXTO
"""
import argparse
import json

from reqreply import Client, RemoteRef, RequestTimeout
from . import ops

p = argparse.ArgumentParser()
p.add_argument("--host", default="127.0.0.1")
p.add_argument("--port", type=int, default=9000)
p.add_argument("--timeout", type=float, default=1.0)
p.add_argument("--retries", type=int, default=3)
p.add_argument("--drop", type=float, default=0.0, help="probabilidade de perder requisições enviadas")
p.add_argument("--ack", action="store_true", help="usa o protocolo RRA")
p.add_argument("cmd")
p.add_argument("args", nargs="*")
a = p.parse_args()

ref = RemoteRef(a.host, a.port)
with Client(a.timeout, a.retries, a.ack, a.drop) as c:
    try:
        if a.cmd == "echo":
            print(c.do_operation(ref, ops.ECHO, " ".join(a.args).encode()).decode())
        elif a.cmd == "add":
            print(json.loads(c.do_operation(ref, ops.ADD, json.dumps([int(x) for x in a.args]).encode())))
        elif a.cmd == "inc":
            print("contador =", json.loads(c.do_operation(ref, ops.INCREMENT)))
        elif a.cmd == "counter":
            print("contador =", json.loads(c.do_operation(ref, ops.GET_COUNTER)))
        elif a.cmd == "sleep":
            print("contador =", json.loads(c.do_operation(ref, ops.SLEEP, json.dumps(float(a.args[0])).encode())))
        elif a.cmd == "oneway":
            c.do_operation(ref, ops.ECHO, " ".join(a.args).encode(), expect_reply=False)
            print("enviado (protocolo R, sem resposta)")
        else:
            p.error("comando desconhecido")
    except RequestTimeout as e:
        print("FALHA:", e)
