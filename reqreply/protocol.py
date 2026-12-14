"""Formato das mensagens do protocolo de requisição-resposta (Coulouris, Fig. 5.4).

Layout binário (ordem de bytes de rede / big-endian)::

    +-------------+-----------+-------------+------+---------+------+-----------+
    | messageType | requestId | operationId | port | hostLen | host | arguments |
    |   1 byte    |  4 bytes  |   4 bytes   | 2 B  |  1 B    | N B  |  restante |
    +-------------+-----------+-------------+------+---------+------+-----------+

* ``messageType``     : 0=Request, 1=Reply, 2=Ack (RRA), 3=OneWay (protocolo R)
* ``requestId``       : inteiro sem sinal de 32 bits (volta a zero ao estourar)
* ``operationId``     : identificador da operação a invocar
* ``port`` + ``host`` : a *remoteReference* (RemoteRef) do servidor
* ``arguments``       : vetor de bytes (argumentos ou resultados empacotados)
"""
from __future__ import annotations

import struct
from dataclasses import dataclass

REQUEST = 0   # mensagem de requisição
REPLY = 1     # mensagem de resposta
ACK = 2       # confirmação da resposta (protocolo RRA)
ONE_WAY = 3   # requisição sem resposta (protocolo R)

MAX_DATAGRAM = 65507          # maior payload possível de um datagrama UDP/IPv4
ID_MASK = 0xFFFFFFFF          # requestId é um inteiro sem sinal de 32 bits

_HEADER = struct.Struct("!BIiHB")


class ProtocolError(Exception):
    """Datagrama recebido não está no formato esperado."""


@dataclass(frozen=True)
class RemoteRef:
    """Referência remota: endereço de Internet e porta do servidor (classe RemoteRef do livro)."""
    host: str
    port: int

    @property
    def address(self) -> tuple:
        """Retorna ``(host, port)``, pronto para ``socket.sendto``."""
        return (self.host, self.port)


@dataclass
class Message:
    """Mensagem de requisição/resposta com os campos da Figura 5.4."""
    message_type: int
    request_id: int
    remote_ref: RemoteRef
    operation_id: int
    arguments: bytes = b""


def encode(msg: Message) -> bytes:
    """Empacota uma :class:`Message` em bytes (cabeçalho fixo + host + argumentos)."""
    host = msg.remote_ref.host.encode("utf-8")
    if len(host) > 255:
        raise ValueError("host muito longo")
    data = _HEADER.pack(msg.message_type, msg.request_id & ID_MASK,
                        msg.operation_id, msg.remote_ref.port, len(host))
    return data + host + msg.arguments


def decode(data: bytes) -> Message:
    """Desempacota bytes em :class:`Message`. Lança :class:`ProtocolError` se inválido."""
    if len(data) < _HEADER.size:
        raise ProtocolError("datagrama menor que o cabeçalho")
    mtype, rid, op, port, hlen = _HEADER.unpack_from(data)
    if mtype not in (REQUEST, REPLY, ACK, ONE_WAY):
        raise ProtocolError(f"messageType inválido: {mtype}")
    end = _HEADER.size + hlen
    if len(data) < end:
        raise ProtocolError("host truncado")
    try:
        host = data[_HEADER.size:end].decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProtocolError("host inválido") from exc
    return Message(mtype, rid, RemoteRef(host, port), op, data[end:])


def next_request_id(current: int) -> int:
    """Próximo requestId da sequência crescente; volta a 0 após 2**32 - 1."""
    return (current + 1) & ID_MASK


def is_older(a: int, b: int) -> bool:
    """True se o id ``a`` é anterior ao id ``b`` (aritmética de números de sequência, com wrap-around)."""
    return a != b and ((b - a) & ID_MASK) < 2 ** 31
