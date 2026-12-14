"""Operações do serviço de demonstração (despachante do servidor)."""
import json
import threading
import time

ECHO, ADD, INCREMENT, SLEEP, GET_COUNTER = 1, 2, 3, 4, 5

_counter = 0
_lock = threading.Lock()


def handler(operation_id: int, arguments: bytes) -> bytes:
    """ECHO e ADD e GET_COUNTER são idempotentes; INCREMENT não é (soma 1 ao contador)."""
    global _counter
    if operation_id == ECHO:
        return arguments
    if operation_id == ADD:
        a, b = json.loads(arguments)
        return json.dumps(a + b).encode()
    if operation_id == INCREMENT:
        with _lock:
            _counter += 1
            return json.dumps(_counter).encode()
    if operation_id == SLEEP:
        time.sleep(float(json.loads(arguments)))
        with _lock:
            _counter += 1
            return json.dumps(_counter).encode()
    if operation_id == GET_COUNTER:
        return json.dumps(_counter).encode()
    raise ValueError(f"operação desconhecida: {operation_id}")
