"""An in-memory node for the distributed computing lab."""

import json
import os
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from queue import Queue
from threading import Lock, Thread
from time import sleep
from urllib.parse import unquote, urlsplit
from uuid import uuid4


def covers(clock, other):
    return all(clock.get(peer, 0) >= count for peer, count in other.items())


class Snapshot:
    def __init__(self, balance, peers):
        self.balance = balance
        self.open_channels = set(peers)
        self.in_flight = {peer: [] for peer in peers}

    def result(self):
        return {
            "done": not self.open_channels,
            "balance": self.balance,
            "in_flight": {peer: amounts.copy() for peer, amounts in self.in_flight.items()},
        }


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
        self.store = {}
        self.write_counters = {}
        self.balance = 1000
        self.snapshots = {}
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
        if event["kind"] == "chat":
            self.pending.append(event)
            self.deliver_pending()
        elif event["kind"] == "version":
            self.keep_version(event["key"], event["version"])
        elif event["kind"] == "transfer":
            self.receive_transfer(sender, event["amount"])
        elif event["kind"] == "marker":
            self.receive_marker(sender, event["id"])
        else:
            raise ValueError("unknown replication event")
        self.received[sender] = sequence

    def put(self, key, value, context):
        clock = context.copy()
        count = max(self.write_counters.get(key, 0), clock.get(self.name, 0)) + 1
        self.write_counters[key] = count
        clock[self.name] = count
        version = {"value": value, "vc": clock}
        self.keep_version(key, version)
        self.broadcast({"kind": "version", "key": key, "version": version})

    def keep_version(self, key, version):
        versions = self.store.get(key, [])
        clock = version["vc"]
        if any(covers(current["vc"], clock) for current in versions):
            return
        self.store[key] = [
            current for current in versions if not covers(clock, current["vc"])
        ] + [version]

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

    def transfer(self, peer, amount):
        if peer not in self.peers or type(amount) is not int or not 0 < amount <= self.balance:
            raise ValueError("invalid transfer")
        self.balance -= amount
        self.outboxes[peer].put({"kind": "transfer", "amount": amount})

    def receive_transfer(self, sender, amount):
        self.balance += amount
        for snapshot in self.snapshots.values():
            if sender in snapshot.open_channels:
                snapshot.in_flight[sender].append(amount)

    def start_snapshot(self, snapshot_id):
        snapshot = Snapshot(self.balance, self.peers)
        self.snapshots[snapshot_id] = snapshot
        # The node lock orders these markers after all earlier outgoing transfers
        # and before any subsequent transfer can enter a channel.
        self.broadcast({"kind": "marker", "id": snapshot_id})
        return snapshot

    def receive_marker(self, sender, snapshot_id):
        snapshot = self.snapshots.get(snapshot_id)
        if snapshot is None:
            snapshot = self.start_snapshot(snapshot_id)
        snapshot.open_channels.discard(sender)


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
        path = urlsplit(self.path).path
        if path == "/health":
            return self.reply(200, {"node": node.name})
        if path == "/log":
            with node.lock:
                messages = node.messages.copy()
            return self.reply(200, {"messages": messages})
        if path == "/balance":
            with node.lock:
                balance = node.balance
            return self.reply(200, {"balance": balance})
        if path.startswith("/snapshot/"):
            snapshot_id = path[len("/snapshot/"):]
            with node.lock:
                snapshot = node.snapshots.get(snapshot_id)
                result = snapshot.result() if snapshot is not None else None
            if result is None:
                return self.reply(404, {"error": "unknown snapshot"})
            return self.reply(200, result)
        if path.startswith("/kv/"):
            key = unquote(path[len("/kv/"):])
            with node.lock:
                versions = node.store.get(key, [])
            return self.reply(200, {"versions": versions})
        self.reply(404, {"error": "unknown path"})

    def do_POST(self):
        node = self.server.node
        path = urlsplit(self.path).path
        if path not in ("/say", "/replicate", "/transfer", "/snapshot"):
            return self.reply(404, {"error": "unknown path"})
        result = {}
        try:
            body = self.body()
            with node.lock:
                if path == "/say":
                    node.say(body["text"])
                elif path == "/replicate":
                    node.receive(body["from"], body["seq"], body["event"])
                elif path == "/transfer":
                    node.transfer(body["to"], body["amount"])
                elif path == "/snapshot":
                    snapshot_id = uuid4().hex
                    node.start_snapshot(snapshot_id)
                    result = {"id": snapshot_id}
        except (KeyError, TypeError, ValueError):
            return self.reply(400, {"error": "invalid request"})
        self.reply(200, result)

    def do_PUT(self):
        path = urlsplit(self.path).path
        if not path.startswith("/kv/"):
            return self.reply(404, {"error": "unknown path"})
        key = unquote(path[len("/kv/"):])
        node = self.server.node
        try:
            body = self.body()
            context = body.get("context", {})
            if not isinstance(context, dict) or any(
                type(count) is not int or count < 0 for count in context.values()
            ):
                raise ValueError("invalid version context")
            with node.lock:
                node.put(key, body["value"], context)
        except (AttributeError, KeyError, TypeError, ValueError):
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
