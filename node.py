"""An in-memory node for the distributed computing lab."""

import json
import os
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from queue import Queue
from threading import Lock, Thread
from time import sleep


class Node:
    def __init__(self, name, peers):
        self.name = name
        self.peers = peers
        self.lock = Lock()
        self.lamport = 0
        self.clock = {}
        self.messages = []
        self.delivered = {}
        self.pending = []
        self.received = {}
        self.outboxes = {peer: Queue() for peer in peers}
        for peer, address in peers.items():
            Thread(target=self.send, args=(address, self.outboxes[peer]), daemon=True).start()

    def send(self, address, outbox):
        sequence = 0
        while True:
            event = outbox.get()
            sequence += 1
            data = json.dumps({"from": self.name, "seq": sequence, "event": event})
            while True:
                connection = HTTPConnection(address, timeout=0.7)
                try:
                    connection.request("POST", "/replicate", data,
                                       {"Content-Type": "application/json"})
                    with connection.getresponse() as response:
                        response.read()
                        if response.status == 200:
                            break
                except (OSError, HTTPException):
                    pass
                finally:
                    connection.close()
                sleep(0.1)

    def broadcast(self, event):
        for outbox in self.outboxes.values():
            outbox.put(event)

    def say(self, text):
        self.lamport += 1
        self.tick()
        message = {
            "text": text, "from": self.name, "lamport": self.lamport,
            "vc": self.clock.copy(),
        }
        seen = self.delivered.copy()
        self.deliver(message)
        self.broadcast({"kind": "chat", "message": message, "seen": seen})

    def receive(self, sender, sequence, event):
        # A retry after a lost acknowledgment must have no side effects.
        if sequence <= self.received.get(sender, 0):
            return
        self.pending.append(event)
        self.deliver_pending()
        self.received[sender] = sequence

    def deliver_pending(self):
        while self.pending:
            waiting = []
            for event in self.pending:
                if any(self.delivered.get(peer, 0) < count
                       for peer, count in event["seen"].items()):
                    waiting.append(event)
                    continue
                message = event["message"]
                self.lamport = max(self.lamport, message["lamport"]) + 1
                for peer, count in message["vc"].items():
                    self.clock[peer] = max(self.clock.get(peer, 0), count)
                self.tick()
                self.deliver(message)
            if len(waiting) == len(self.pending):
                return
            self.pending = waiting

    def deliver(self, message):
        self.messages.append(message)
        sender = message["from"]
        self.delivered[sender] = self.delivered.get(sender, 0) + 1

    def tick(self):
        self.clock[self.name] = self.clock.get(self.name, 0) + 1


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")

    def do_GET(self):
        node = self.server.node
        if self.path == "/health":
            return self.reply(200, {"node": node.name})
        if self.path == "/log":
            with node.lock:
                messages = node.messages.copy()
            return self.reply(200, {"messages": messages})
        self.reply(404, {"error": "unknown path"})

    def do_POST(self):
        node = self.server.node
        if self.path not in ("/say", "/replicate"):
            return self.reply(404, {"error": "unknown path"})
        try:
            body = self.body()
            with node.lock:
                if self.path == "/say":
                    node.say(body["text"])
                else:
                    node.receive(body["from"], body["seq"], body["event"])
        except (KeyError, TypeError, ValueError):
            return self.reply(400, {"error": "invalid request"})
        self.reply(200, {})

    def log_message(self, *args):
        pass


def main():
    name = os.environ["NODE_ID"]
    peers = {
        address.split(":", 1)[0]: address
        for address in os.environ["PEERS"].split(",") if address
    }
    with ThreadingHTTPServer(("0.0.0.0", 8000), Handler) as server:
        server.node = Node(name, peers)
        server.serve_forever()


if __name__ == "__main__":
    main()
