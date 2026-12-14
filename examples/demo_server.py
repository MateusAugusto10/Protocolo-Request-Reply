"""Servidor de demonstração.  Uso: python -m examples.demo_server [--port 9000] [--drop 0.3] [--no-history]"""
import argparse

from reqreply import Server
from .ops import handler

p = argparse.ArgumentParser()
p.add_argument("--port", type=int, default=9000)
p.add_argument("--drop", type=float, default=0.0, help="probabilidade de perder respostas enviadas")
p.add_argument("--no-history", action="store_true", help="desliga filtro de duplicatas/histórico")
a = p.parse_args()

server = Server("0.0.0.0", a.port, use_history=not a.no_history, drop_probability=a.drop)
print(f"Servidor escutando na porta {server.port} (histórico={'off' if a.no_history else 'on'}, drop={a.drop})")
try:
    server.serve_forever(handler, threaded=True)
except KeyboardInterrupt:
    server.close()
