"""
The demo's cluster: five RaftNodes from core/raft.py, unmodified, on a simulated
network. The page calls step() with elapsed time and draws snapshot().

The network is the only thing invented here. It delays every message, can drop a
fraction of them, and respects crashed nodes and partitions: a message between two
nodes that cannot reach each other is lost, exactly as a TCP call that times out is
lost in core/node.py.
"""

import json
import random

from core.raft import LEADER, RaftNode, Timing

TYPE_SHORT = {
    "RequestVote": "vote?",
    "RequestVoteResponse": "vote",
    "AppendEntries": "append",
    "AppendEntriesResponse": "ack",
}


class Cluster:
    def __init__(self, n=5, seed=None):
        self.rng = random.Random(seed)
        self.now = 0.0
        self.ids = list(range(1, n + 1))
        self.timing = Timing(election_min=1.5, election_max=3.0, heartbeat=0.5)
        self.delay = (0.12, 0.35)
        self.drop = 0.0
        self.down = set()
        self.cut = set()          # nodes isolated from everyone else
        self.flight = []          # messages in the air
        self.seq = 0
        self.events = []
        self.nodes = {}
        for i in self.ids:
            node = RaftNode(i, [p for p in self.ids if p != i], self.timing, random.Random(self.rng.random()),
                            on_apply=lambda idx, cmd, i=i: self._applied(i, idx, cmd))
            node.start(self.now)
            self.nodes[i] = node
        self._last = {i: (n.state, n.current_term) for i, n in self.nodes.items()}

    # ------------------------------------------------------------------ events

    def _event(self, text, kind="info"):
        self.events.append({"t": round(self.now, 2), "text": text, "kind": kind})
        del self.events[:-80]

    def _applied(self, node, index, command):
        if command.get("op") == "SET" and node == self._leader_id():
            self._event(f"committed #{index}: {command['key']} = {command['value']}", "ok")

    def _leader_id(self):
        leaders = [n for i, n in self.nodes.items() if i not in self.down and n.state == LEADER]
        return max(leaders, key=lambda n: n.current_term).node_id if leaders else None

    # ----------------------------------------------------------------- network

    def reachable(self, a, b):
        if a in self.down or b in self.down:
            return False
        # A partitioned node is cut off from every other node.
        return not (a in self.cut or b in self.cut)

    def _send(self, frm, to, msg, kind):
        self.seq += 1
        dropped = self.rng.random() < self.drop
        self.flight.append({
            "id": self.seq, "from": frm, "to": to, "msg": msg, "kind": kind, "sent": self.now,
            "arrive": self.now + self.rng.uniform(*self.delay), "dropped": dropped,
        })

    def step(self, dt):
        self.now += dt
        due = [m for m in self.flight if m["arrive"] <= self.now]
        self.flight = [m for m in self.flight if m["arrive"] > self.now]
        for m in due:
            if m["dropped"] or not self.reachable(m["from"], m["to"]):
                continue
            node = self.nodes[m["to"]]
            if m["kind"] == "request":
                response = node.handle_request(m["msg"], self.now)
                self._send(m["to"], m["from"], response, "response")
            else:
                for follow in node.handle_response(m["msg"], self.now):
                    to = follow.pop("to")
                    self._send(m["to"], to, follow, "request")
        for i, node in self.nodes.items():
            if i in self.down:
                continue
            for req in node.tick(self.now):
                to = req.pop("to")
                self._send(i, to, req, "request")
        self._note_transitions()

    def _note_transitions(self):
        for i, n in self.nodes.items():
            view = (n.state, n.current_term)
            if view != self._last[i] and i not in self.down:
                if n.state == LEADER:
                    self._event(f"node {i} won the election for term {n.current_term}", "leader")
                elif n.state == "candidate":
                    self._event(f"node {i} timed out and stands for term {n.current_term}", "candidate")
                self._last[i] = view

    # ---------------------------------------------------------------- controls

    def crash(self, i):
        self.down.add(i)
        self.flight = [m for m in self.flight if m["from"] != i]
        self._event(f"node {i} crashed", "err")

    def recover(self, i):
        self.down.discard(i)
        self.nodes[i].restart(self.now)
        self._last[i] = (self.nodes[i].state, self.nodes[i].current_term)
        self._event(f"node {i} restarted with its term, vote and log, and nothing else", "info")

    def toggle_cut(self, i):
        if i in self.cut:
            self.cut.discard(i)
            self._event(f"node {i} reconnected", "info")
        else:
            self.cut.add(i)
            self._event(f"node {i} partitioned from the cluster", "err")

    def write(self, key, value):
        leader = self._leader_id()
        if leader is None:
            self._event(f"write {key} = {value} refused: no leader", "err")
            return 0
        index = self.nodes[leader].propose({"op": "SET", "key": key, "value": value})
        self._event(f"node {leader} appended #{index}: {key} = {value}", "info")
        return index

    # ---------------------------------------------------------------- snapshot

    def snapshot(self):
        nodes = []
        for i, n in self.nodes.items():
            deadline = n.election_deadline - self.now
            nodes.append({
                "id": i, "state": n.state, "term": n.current_term, "votedFor": n.voted_for,
                "leader": n.leader_id, "down": i in self.down, "cut": i in self.cut,
                "commit": n.commit_index, "votes": sorted(n.votes),
                "timeout": max(0.0, deadline), "timeoutSpan": self.timing.election_max,
                "log": [{"term": e.term, "op": e.command.get("op"), "key": e.command.get("key"),
                         "value": e.command.get("value")} for e in n.log],
                "store": n.kv.kv_store,
            })
        flight = [{
            "id": m["id"], "from": m["from"], "to": m["to"], "kind": m["kind"],
            "type": TYPE_SHORT.get(m["msg"]["rpc_type"], m["msg"]["rpc_type"]),
            "heartbeat": m["msg"].get("rpc_type") == "AppendEntries" and not m["msg"].get("entries"),
            "granted": m["msg"].get("vote_granted", m["msg"].get("success")),
            "progress": (self.now - m["sent"]) / max(1e-9, m["arrive"] - m["sent"]),
            "doomed": m["dropped"] or not self.reachable(m["from"], m["to"]),
        } for m in self.flight]
        return json.dumps({"now": self.now, "nodes": nodes, "flight": flight, "events": self.events,
                           "leader": self._leader_id()})
