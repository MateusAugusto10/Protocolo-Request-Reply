"""Lado cliente: operação ``doOperation`` do protocolo de requisição-resposta (Seção 5.2)."""
from __future__ import annotations

import random
import socket
import threading
import time
from typing import Optional

from .protocol import (ACK, MAX_DATAGRAM, ONE_WAY, REPLY, REQUEST, Message,
                       ProtocolError, RemoteRef, decode, encode,
                       next_request_id)


class RequestTimeout(Exception):
    """Nenhuma resposta recebida após todas as retransmissões (exceção citada no livro)."""


class Client:
    """Cliente do protocolo. Faz uma requisição por vez (como assumido no livro).

    :param timeout:  segundos de espera pela resposta a cada tentativa.
    :param max_retries: retransmissões da requisição após o 1º envio.
    :param ack: se True, usa o protocolo RRA (envia confirmação da resposta).
    :param drop_probability: probabilidade de descartar um datagrama enviado
        (apenas para simular falhas por omissão em testes).
    :param rng: gerador aleatório opcional (``random.Random``) para testes determinísticos.
    """

    def __init__(self, timeout: float = 1.0, max_retries: int = 3, ack: bool = False,
                 drop_probability: float = 0.0, rng: Optional[random.Random] = None):
        self.timeout = timeout
        self.max_retries = max_retries
        self.ack = ack
        self.drop_probability = drop_probability
        self._rng = rng or random.Random()
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.bind(("", 0))
        # Começa em valor aleatório: evita colisão com o histórico do servidor
        # caso uma porta efêmera seja reutilizada por outro cliente.
        self._request_id = self._rng.getrandbits(32)
        self._lock = threading.Lock()

    # ------------------------------------------------------------------ API
    def do_operation(self, remote_ref: RemoteRef, operation_id: int,
                     arguments: bytes = b"", expect_reply: bool = True) -> Optional[bytes]:
        """Invoca uma operação remota (``doOperation`` do livro).

        Como funciona:
        1. gera um novo ``requestId`` e monta a mensagem Request;
        2. envia o datagrama ao servidor indicado em ``remote_ref``;
        3. bloqueia em ``recvfrom`` até chegar um Reply com o mesmo ``requestId``
           (respostas de chamadas anteriores atrasadas são descartadas);
        4. se o tempo limite esgota, retransmite a *mesma* requisição (mesmo id,
           para o servidor poder filtrar duplicatas), até ``max_retries`` vezes;
        5. esgotadas as tentativas, lança :class:`RequestTimeout`.

        Com ``expect_reply=False`` usa o protocolo R: envia uma única mensagem
        e retorna ``None`` imediatamente, sem esperar resposta.

        :return: vetor de bytes com o resultado (argumentos da resposta).
        """
        with self._lock:
            self._request_id = next_request_id(self._request_id)
            rid = self._request_id
            mtype = REQUEST if expect_reply else ONE_WAY
            data = encode(Message(mtype, rid, remote_ref, operation_id, arguments))
            if len(data) > MAX_DATAGRAM:
                raise ValueError("requisição maior que um datagrama UDP")
            if not expect_reply:
                self._send(data, remote_ref.address)
                return None

            for _ in range(self.max_retries + 1):
                self._send(data, remote_ref.address)
                result = self._wait_reply(rid)
                if result is not None:
                    if self.ack:                      # protocolo RRA
                        self._send(encode(Message(ACK, rid, remote_ref, 0)), remote_ref.address)
                    return result.arguments
            raise RequestTimeout(
                f"sem resposta de {remote_ref.host}:{remote_ref.port} "
                f"após {self.max_retries + 1} tentativas")

    def close(self) -> None:
        """Fecha o socket do cliente."""
        self._sock.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    # ------------------------------------------------------------ internos
    def _send(self, data: bytes, address: tuple) -> None:
        """Envia um datagrama (ou o 'perde', se a simulação de omissão estiver ativa)."""
        if self.drop_probability and self._rng.random() < self.drop_probability:
            return
        self._sock.sendto(data, address)

    def _wait_reply(self, request_id: int) -> Optional[Message]:
        """Espera até ``timeout`` s por um Reply de ``request_id``; None se esgotar."""
        deadline = time.monotonic() + self.timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            self._sock.settimeout(remaining)
            try:
                raw, _ = self._sock.recvfrom(MAX_DATAGRAM)
            except socket.timeout:
                return None
            try:
                msg = decode(raw)
            except ProtocolError:
                continue
            if msg.message_type == REPLY and msg.request_id == request_id:
                return msg
            # resposta de requisição antiga (atrasada/duplicada): ignora
