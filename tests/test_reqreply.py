import json
import random
import socket
import threading
import time
import unittest

from examples import ops
from reqreply import Client, RemoteRef, RequestTimeout, Server
from reqreply.protocol import (REQUEST, Message, decode, encode, is_older,
                               next_request_id)


def start_server(**kw):
    threaded = kw.pop("threaded", False)
    s = Server("127.0.0.1", 0, **kw)
    t = threading.Thread(target=s.serve_forever, args=(ops.handler, threaded), daemon=True)
    t.start()
    return s


def counter():
    return ops._counter


class ProtocolTests(unittest.TestCase):
    def test_encode_decode_roundtrip(self):
        m = Message(REQUEST, 123, RemoteRef("10.0.0.1", 8080), 7, b"\x00abc\xff")
        self.assertEqual(decode(encode(m)), m)

    def test_request_id_wraparound(self):
        self.assertEqual(next_request_id(2 ** 32 - 1), 0)
        self.assertTrue(is_older(2 ** 32 - 1, 1))
        self.assertFalse(is_older(5, 5))


class RequestReplyTests(unittest.TestCase):
    def setUp(self):
        ops._counter = 0
        self.server = start_server()
        self.ref = self.server.remote_ref()

    def tearDown(self):
        self.server.close()

    def test_echo_and_add(self):
        with Client() as c:
            self.assertEqual(c.do_operation(self.ref, ops.ECHO, b"ola"), b"ola")
            self.assertEqual(json.loads(c.do_operation(self.ref, ops.ADD, b"[2, 3]")), 5)

    def test_timeout_without_server(self):
        dead = RemoteRef("127.0.0.1", 9)  # ninguém responde
        with Client(timeout=0.1, max_retries=2) as c:
            with self.assertRaises(RequestTimeout):
                c.do_operation(dead, ops.ECHO, b"x")

    def test_one_way(self):
        with Client() as c:
            self.assertIsNone(c.do_operation(self.ref, ops.ECHO, b"x", expect_reply=False))

    def test_duplicate_request_executed_once_and_reply_resent(self):
        raw = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        raw.settimeout(2)
        data = encode(Message(REQUEST, 7, self.ref, ops.INCREMENT, b""))
        raw.sendto(data, self.ref.address)
        raw.sendto(data, self.ref.address)          # duplicata
        r1, _ = raw.recvfrom(2048)
        r2, _ = raw.recvfrom(2048)                   # resposta retransmitida do histórico
        self.assertEqual(decode(r1).arguments, decode(r2).arguments)
        self.assertEqual(counter(), 1)               # executou só uma vez
        raw.close()

    def test_rra_ack_clears_history(self):
        with Client(ack=True) as c:
            c.do_operation(self.ref, ops.ECHO, b"x")
            for _ in range(50):
                if self.server.history_size() == 0:
                    break
                time.sleep(0.02)
        self.assertEqual(self.server.history_size(), 0)


class FaultToleranceTests(unittest.TestCase):
    def setUp(self):
        ops._counter = 0

    def test_slow_operation_not_reexecuted_on_retransmission(self):
        server = start_server(threaded=True)
        try:
            with Client(timeout=0.15, max_retries=10) as c:
                result = c.do_operation(server.remote_ref(), ops.SLEEP, b"0.5")
            self.assertEqual(json.loads(result), 1)
            self.assertEqual(counter(), 1)
        finally:
            server.close()

    def test_at_most_once_under_message_loss(self):
        server = start_server(drop_probability=0.3, rng=random.Random(1))
        try:
            ok = 0
            with Client(timeout=0.05, max_retries=30, drop_probability=0.3,
                        rng=random.Random(2)) as c:
                for _ in range(20):
                    c.do_operation(server.remote_ref(), ops.INCREMENT)
                    ok += 1
            self.assertEqual(counter(), ok)          # nenhuma execução duplicada
        finally:
            server.close()

    def test_without_history_duplicates_reexecute(self):
        server = start_server(use_history=False)
        try:
            raw = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            raw.settimeout(2)
            data = encode(Message(REQUEST, 9, server.remote_ref(), ops.INCREMENT, b""))
            raw.sendto(data, server.remote_ref().address)
            raw.sendto(data, server.remote_ref().address)
            raw.recvfrom(2048); raw.recvfrom(2048)
            self.assertEqual(counter(), 2)           # pelo menos uma vez
            raw.close()
        finally:
            server.close()


if __name__ == "__main__":
    unittest.main()
