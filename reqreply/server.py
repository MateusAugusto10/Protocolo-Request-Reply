"""Lado servidor: ``getRequest`` e ``sendReply`` (Seção 5.2), com filtragem de
duplicatas e histórico de respostas (semântica *no máximo uma vez*)."""
from __future__ import annotations

import random
import socket
import threading
import time
from dataclasses import dataclass
from typing import Callable, Dict, Optional, Tuple

from .protocol import (ACK, MAX_DATAGRAM, ONE_WAY, REPLY, REQUEST, Message,
                       ProtocolError, RemoteRef, decode, encode, is_older)


@dataclass
class Request:
    """Requisição entregue por :meth:`Server.get_request`."""
    client_host: str
    client_port: int
    request_id: int
    operation_id: int
    arguments: bytes
    needs_reply: bool = True      # False no protocolo R (ONE_WAY)


@dataclass
class _HistoryEntry:
    request_id: int
    reply: Optional[bytes]        # datagrama de resposta já codificado (None = em execução)
    timestamp: float


class Server:
    """Servidor do protocolo de requisição-resposta sobre UDP.

    :param host/port: endereço onde escutar (porta 0 = o SO escolhe; veja :attr:`port`).
    :param use_history: se True (padrão) mantém histórico e filtra duplicatas
        (no máximo uma vez). Se False, requisições repetidas são re-executadas
        (pelo menos uma vez) — aceitável só se todas as operações são idempotentes.
    :param history_ttl: segundos após os quais respostas do histórico são descartadas
        (clientes que terminam não enviam confirmação da última resposta).
    :param drop_probability: simula perda de datagramas enviados (testes).
    """

    def __init__(self, host: str = "0.0.0.0", port: int = 0, use_history: bool = True,
                 history_ttl: float = 60.0, drop_probability: float = 0.0,
                 rng: Optional[random.Random] = None):
        self.use_history = use_history
        self.history_ttl = history_ttl
        self.drop_probability = drop_probability
        self._rng = rng or random.Random()
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.bind((host, port))
        self._host = host
        self._history: Dict[Tuple[str, int], _HistoryEntry] = {}
        self._lock = threading.Lock()
        self._stopped = threading.Event()

    @property
    def port(self) -> int:
        """Porta efetivamente usada pelo servidor."""
        return self._sock.getsockname()[1]

    def remote_ref(self, host: str = "127.0.0.1") -> RemoteRef:
        """Retorna uma :class:`RemoteRef` que os clientes podem usar para chegar a este servidor."""
        return RemoteRef(host, self.port)

    def history_size(self) -> int:
        """Número de entradas atualmente no histórico."""
        with self._lock:
            return len(self._history)

    # ------------------------------------------------------------------ API
    def get_request(self, timeout: Optional[float] = None) -> Request:
        """Obtém a próxima requisição *nova* (``getRequest`` do livro).

        Bloqueia lendo datagramas da porta do servidor e trata, internamente:

        * **Ack** (RRA): remove do histórico a resposta confirmada;
        * **requisição duplicada com resposta no histórico**: retransmite a
          resposta guardada, *sem* re-executar a operação;
        * **duplicada ainda em execução** ou **atrasada/antiga**: descarta;
        * **datagramas malformados**: descarta.

        Só retorna quando chega uma requisição que deve ser executada.
        Lança ``socket.timeout`` se ``timeout`` (s) esgotar.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            self._purge_history()
            if deadline is None:
                self._sock.settimeout(None)
            else:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise socket.timeout("get_request: tempo esgotado")
                self._sock.settimeout(remaining)
            raw, addr = self._sock.recvfrom(MAX_DATAGRAM)
            try:
                msg = decode(raw)
            except ProtocolError:
                continue

            if msg.message_type == ACK:
                self._handle_ack(addr, msg.request_id)
                continue
            if msg.message_type == ONE_WAY:
                return Request(addr[0], addr[1], msg.request_id, msg.operation_id,
                               msg.arguments, needs_reply=False)
            if msg.message_type != REQUEST:
                continue

            if not self.use_history:
                return Request(addr[0], addr[1], msg.request_id, msg.operation_id, msg.arguments)

            resend = None
            with self._lock:
                entry = self._history.get(addr)
                if entry is not None and entry.request_id == msg.request_id:
                    resend = entry.reply          # duplicata (pode ser None: em execução)
                    is_new = False
                elif entry is not None and is_older(msg.request_id, entry.request_id):
                    is_new = False                # requisição antiga atrasada na rede
                else:
                    # nova requisição: também funciona como confirmação da resposta anterior
                    self._history[addr] = _HistoryEntry(msg.request_id, None, time.monotonic())
                    is_new = True
            if is_new:
                return Request(addr[0], addr[1], msg.request_id, msg.operation_id, msg.arguments)
            if resend is not None:
                self._send(resend, addr)          # retransmite sem re-executar

    def send_reply(self, reply: bytes, client_host: str, client_port: int,
                   request_id: int) -> None:
        """Envia a resposta ao cliente (``sendReply`` do livro).

        Acrescenta o ``requestId`` (cópia do da requisição, para o cliente casar
        resposta e requisição) — parâmetro extra em relação à assinatura do livro.
        A resposta já codificada é guardada no histórico para retransmissão.
        """
        data = encode(Message(REPLY, request_id, RemoteRef(self._host, self.port), 0, reply))
        if len(data) > MAX_DATAGRAM:
            raise ValueError("resposta maior que um datagrama UDP")
        addr = (client_host, client_port)
        if self.use_history:
            with self._lock:
                entry = self._history.get(addr)
                if entry is not None and entry.request_id == request_id:
                    entry.reply = data
                    entry.timestamp = time.monotonic()
        self._send(data, addr)

    def serve_forever(self, handler: Callable[[int, bytes], bytes], threaded: bool = False) -> None:
        """Laço principal: ``getRequest`` → *select* da operação → executa → ``sendReply``.

        ``handler(operation_id, arguments) -> bytes`` faz o papel do despachante.
        Com ``threaded=True`` cada requisição é executada em uma thread (assim
        duplicatas que chegam durante uma operação longa são descartadas como
        'em execução'). Termina quando :meth:`close` é chamado.
        """
        while not self._stopped.is_set():
            try:
                req = self.get_request(timeout=0.5)
            except socket.timeout:
                continue
            except OSError:
                if self._stopped.is_set():
                    break
                raise
            if threaded:
                threading.Thread(target=self._dispatch, args=(req, handler), daemon=True).start()
            else:
                self._dispatch(req, handler)

    def close(self) -> None:
        """Encerra o servidor e fecha o socket."""
        self._stopped.set()
        self._sock.close()

    # ------------------------------------------------------------ internos
    def _dispatch(self, req: Request, handler: Callable[[int, bytes], bytes]) -> None:
        """Executa a operação e responde. Se o handler falhar, nada é enviado e a
        entrada é esquecida, para que uma retransmissão possa tentar de novo."""
        try:
            result = handler(req.operation_id, req.arguments)
        except Exception as exc:  # noqa: BLE001
            print(f"[servidor] erro na operação {req.operation_id}: {exc!r}")
            with self._lock:
                self._history.pop((req.client_host, req.client_port), None)
            return
        if req.needs_reply:
            self.send_reply(result, req.client_host, req.client_port, req.request_id)

    def _handle_ack(self, addr: tuple, request_id: int) -> None:
        """Ack de ``request_id`` confirma essa resposta e todas as anteriores."""
        with self._lock:
            entry = self._history.get(addr)
            if entry is not None and (entry.request_id == request_id
                                      or is_older(entry.request_id, request_id)):
                del self._history[addr]

    def _purge_history(self) -> None:
        """Descarta respostas antigas (limita o uso de memória do histórico)."""
        if not self.use_history:
            return
        limit = time.monotonic() - self.history_ttl
        with self._lock:
            for key in [k for k, e in self._history.items() if e.timestamp < limit]:
                del self._history[key]

    def _send(self, data: bytes, addr: tuple) -> None:
        if self.drop_probability and self._rng.random() < self.drop_probability:
            return
        self._sock.sendto(data, addr)
