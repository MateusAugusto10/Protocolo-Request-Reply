# Protocolo de Requisição-Resposta (Request-Reply) sobre UDP

Implementação em **Python 3 (somente biblioteca padrão)** do protocolo de
requisição-resposta descrito na **Seção 5.2** do livro *Sistemas Distribuídos:
Conceitos e Projeto* (Coulouris, Dollimore, Kindberg, Blair), usando **sockets
UDP** diretamente.

## O que foi implementado (mapeamento com a Seção 5.2)

| Conceito do livro | Onde está |
|---|---|
| Primitivas `doOperation`, `getRequest`, `sendReply` | `Client.do_operation`, `Server.get_request`, `Server.send_reply` |
| Estrutura da mensagem (Fig. 5.4): `messageType`, `requestId`, `remoteReference`, `operationId`, `arguments` | `reqreply/protocol.py` (`Message`, `encode`, `decode`) |
| Classe `RemoteRef` (endereço de Internet + porta) | `protocol.RemoteRef` |
| Identificador de mensagem (`requestId` crescente + identificação do remetente = endereço/porta UDP) | `protocol.next_request_id`, chave `(host, porta)` no servidor |
| Modelo de falhas: omissão, sem garantia de ordem | UDP + `drop_probability` para simular perdas |
| Tempo limite (*timeout*) e retransmissão da requisição | `Client.do_operation` (`timeout`, `max_retries`) |
| Exceção quando nenhum resultado é recebido | `RequestTimeout` |
| Descarte de requisições duplicadas | `Server.get_request` |
| Mensagens de resposta perdidas / **histórico** | `Server._history`, `send_reply`, `_purge_history` |
| Operações idempotentes (histórico dispensável) | `Server(use_history=False)` |
| Estilos **R**, **RR** e **RRA** (Spector) | `expect_reply=False` (R), padrão (RR), `Client(ack=True)` (RRA) |
| Semântica *talvez* / *pelo menos uma vez* / *no máximo uma vez* (5.3.1) | sem retry / `use_history=False` / padrão |

## Estrutura

```
reqreply/
  protocol.py   formato das mensagens, RemoteRef, encode/decode, aritmética de requestId
  client.py     Client.do_operation (+ RequestTimeout)
  server.py     Server.get_request / send_reply / serve_forever
examples/       serviço de demonstração (ops.py), demo_server.py, demo_client.py
tests/          testes automatizados (unittest)
```

## Como testar

Requisitos: Python 3.8+ (nenhuma dependência externa). Execute tudo na raiz do repositório.

### 1. Testes automatizados
```bash
python3 -m unittest discover -v
```
Cobrem: ida e volta do empacotamento; chamada normal; timeout sem servidor;
protocolo R; **duplicata executada uma única vez com a resposta retransmitida
do histórico**; confirmação do RRA limpando o histórico; operação lenta que
estoura o timeout do cliente sem ser re-executada; **no máximo uma vez com 30%
de perda de mensagens**; e re-execução quando o histórico está desligado.

### 2. Demonstração manual (dois terminais)
Terminal 1 – servidor:
```bash
python3 -m examples.demo_server --port 9000
```
Terminal 2 – cliente:
```bash
python3 -m examples.demo_client echo olá mundo      # eco
python3 -m examples.demo_client add 2 3             # 5
python3 -m examples.demo_client inc                 # contador = 1 (operação NÃO idempotente)
python3 -m examples.demo_client counter             # lê o contador
python3 -m examples.demo_client --ack inc           # protocolo RRA
python3 -m examples.demo_client oneway teste        # protocolo R (sem resposta)
python3 -m examples.demo_client sleep 3             # operação lenta (3 s): cliente retransmite, servidor não re-executa
```

### 3. Simulando falhas
```bash
# servidor perde 30% das respostas; cliente perde 50% das requisições
python3 -m examples.demo_server --port 9000 --drop 0.3
python3 -m examples.demo_client --drop 0.5 --retries 20 --timeout 0.1 inc
python3 -m examples.demo_client counter   # aumentou exatamente 1 por 'inc' bem-sucedido
```
Para ver a diferença *pelo menos uma vez*, suba o servidor com `--no-history`:
com perdas, `inc` pode incrementar o contador mais de uma vez por chamada.

## Uso como biblioteca

```python
from reqreply import Server, Client, RemoteRef

# servidor
def handler(operation_id: int, arguments: bytes) -> bytes:
    return arguments if operation_id == 1 else b""
Server("0.0.0.0", 9000).serve_forever(handler)

# cliente
with Client(timeout=1.0, max_retries=3) as c:
    resposta = c.do_operation(RemoteRef("127.0.0.1", 9000), 1, b"ola")
```
Também é possível usar o laço manual do livro:
```python
req = server.get_request()
server.send_reply(b"resultado", req.client_host, req.client_port, req.request_id)
```

## Documentação dos métodos

### `reqreply/protocol.py`
* **`RemoteRef(host, port)`** – referência remota; `.address` devolve `(host, port)`.
* **`Message`** – os campos da Fig. 5.4.
* **`encode(msg) -> bytes`** – grava o cabeçalho fixo (`!BIiHB`: tipo, requestId,
  operationId, porta, tamanho do host), depois o host em UTF-8 e os argumentos.
* **`decode(bytes) -> Message`** – faz o caminho inverso; valida tamanho e tipo e
  lança `ProtocolError` para datagramas inválidos (que cliente/servidor ignoram).
* **`next_request_id(n)`** – `n+1`, voltando a 0 após 2³²−1 (como no livro).
* **`is_older(a, b)`** – compara ids com aritmética de números de sequência
  (correta mesmo após o *wrap-around*); usada para ignorar requisições antigas.

### `Client` (`reqreply/client.py`)
* **`Client(timeout, max_retries, ack, drop_probability, rng)`** – cria um socket
  UDP numa porta efêmera. `ack=True` seleciona o protocolo RRA. O `requestId`
  inicial é aleatório para não colidir com o histórico do servidor se a porta
  for reaproveitada por outro processo.
* **`do_operation(remote_ref, operation_id, arguments=b"", expect_reply=True) -> bytes`**
  (*doOperation*): gera o `requestId`; envia a Request; **bloqueia** esperando a
  Reply com o mesmo `requestId` (descarta respostas atrasadas de chamadas
  anteriores); se o `timeout` expira, **retransmite a mesma requisição** (mesmo id)
  até `max_retries` vezes; se nada chegar, lança `RequestTimeout`. Com
  `ack=True` envia uma mensagem Ack após receber a resposta. Com
  `expect_reply=False` (protocolo R) envia uma vez e retorna `None`.
  Uma chamada por vez por cliente (há um *lock*).
* **`close()`** – fecha o socket (também via `with`).
* `_send` / `_wait_reply` – internos: envio (com perda simulada opcional) e espera
  com prazo, filtrando por tipo e `requestId`.

### `Server` (`reqreply/server.py`)
* **`Server(host, port, use_history, history_ttl, drop_probability, rng)`** – faz
  `bind` do socket UDP. `port` e `remote_ref()` informam onde os clientes devem enviar.
* **`get_request(timeout=None) -> Request`** (*getRequest*): lê datagramas até
  chegar uma requisição **nova**. No caminho trata: *Ack* (apaga a resposta do
  histórico); *duplicata cuja resposta já foi enviada* (retransmite a resposta
  guardada, sem re-executar); *duplicata ainda em execução* ou *requisição antiga*
  (descarta); datagrama inválido (descarta). Uma requisição nova registra uma
  entrada no histórico e também vale como confirmação da resposta anterior do
  mesmo cliente (por isso guarda-se só a última resposta por cliente).
* **`send_reply(reply, client_host, client_port, request_id)`** (*sendReply*):
  monta a Reply copiando o `requestId`, guarda o datagrama no histórico e envia.
  *(O `request_id` é um parâmetro a mais em relação ao livro, necessário para
  copiá-lo na resposta.)*
* **`serve_forever(handler, threaded=False)`** – laço `get_request` → `handler`
  (despachante: escolhe a operação por `operation_id`) → `send_reply`. Com
  `threaded=True` executa cada requisição numa thread. Se o handler lança
  exceção, nenhuma resposta é enviada e a entrada é esquecida (a retransmissão
  do cliente tentará de novo).
* **`close()`** – encerra o laço e fecha o socket.
* **`history_size()`** – nº de entradas do histórico (útil em testes).
* `_purge_history` – remove respostas mais antigas que `history_ttl`, limitando a
  memória (clientes que terminam não confirmam a última resposta).
* `_handle_ack`, `_dispatch`, `_send` – internos.

## Formato da mensagem

```
messageType(1)  requestId(4)  operationId(4)  port(2)  hostLen(1)  host(N)  arguments(resto)
```
`messageType`: 0=Request, 1=Reply, 2=Ack (RRA), 3=OneWay (R). Inteiros em ordem de rede.

## Limitações
* Uma mensagem deve caber em um datagrama UDP (≤ 65507 bytes). O livro (5.2)
  aponta isso como motivo para usar TCP em RPC/RMI genéricos; aqui seguimos a
  versão sobre UDP, que é a descrita nas primitivas do capítulo.
* A ordem das mensagens não é garantida pelo UDP; o protocolo tolera isso via `requestId`.
* Falhas do tipo colapso do servidor perdem o histórico (que fica em memória).
* O código de simulação de perdas (`drop_probability`) existe só para testes.

## Referência
Coulouris, G.; Dollimore, J.; Kindberg, T.; Blair, G. *Sistemas Distribuídos:
Conceitos e Projeto*, 5ª ed., Cap. 5, Seção 5.2.
