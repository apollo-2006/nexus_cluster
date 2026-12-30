import json
from typing import Any, Dict, List, Optional


class RaftRPC:
    """Constructs the RPC payloads defined by the Raft consensus algorithm.

    Builders return plain dicts, which is what RaftNode consumes. `encode` and
    `parse` are the wire format used by the TCP transport.
    """

    @staticmethod
    def request_vote(term: int, candidate_id: int, last_log_index: int, last_log_term: int) -> Dict[str, Any]:
        """Invoked by candidates to gather votes."""
        return {
            "rpc_type": "RequestVote",
            "term": term,
            "candidate_id": candidate_id,
            "last_log_index": last_log_index,
            "last_log_term": last_log_term,
        }

    @staticmethod
    def request_vote_response(term: int, vote_granted: bool, voter_id: int) -> Dict[str, Any]:
        return {"rpc_type": "RequestVoteResponse", "term": term, "vote_granted": vote_granted, "from": voter_id}

    @staticmethod
    def pre_vote(term: int, candidate_id: int, last_log_index: int, last_log_term: int) -> Dict[str, Any]:
        """Asks whether a real election would be won, before starting one.

        term is the term the candidate would stand for, one past its own. Nothing
        changes on either side: the receiver keeps its term and its vote, and the
        sender does not move to that term unless a majority says yes (section 9.6
        of Ongaro's thesis).
        """
        return {
            "rpc_type": "PreVote",
            "term": term,
            "candidate_id": candidate_id,
            "last_log_index": last_log_index,
            "last_log_term": last_log_term,
        }

    @staticmethod
    def pre_vote_response(term: int, vote_granted: bool, voter_id: int, for_term: int) -> Dict[str, Any]:
        """term is the voter's own; for_term echoes the one asked about, so a late
        answer to an earlier round is not counted in this one."""
        return {"rpc_type": "PreVoteResponse", "term": term, "vote_granted": vote_granted,
                "from": voter_id, "for_term": for_term}

    @staticmethod
    def append_entries(term: int, leader_id: int, prev_log_index: int, prev_log_term: int,
                       entries: List[Dict], leader_commit: int, read_round: int = 0) -> Dict[str, Any]:
        """Invoked by leader to replicate log entries and provide heartbeats.

        read_round is echoed back untouched. A leader counts the replies to one
        round to learn that it was still the leader when it started it, which is
        what a linearizable read waits for.
        """
        return {
            "rpc_type": "AppendEntries",
            "term": term,
            "leader_id": leader_id,
            "prev_log_index": prev_log_index,
            "prev_log_term": prev_log_term,
            "entries": entries,
            "leader_commit": leader_commit,
            "read_round": read_round,
        }

    @staticmethod
    def append_entries_response(term: int, success: bool, match_index: int, follower_id: int,
                                conflict_index: Optional[int] = None, read_round: int = 0) -> Dict[str, Any]:
        return {
            "rpc_type": "AppendEntriesResponse",
            "term": term,
            "success": success,
            "match_index": match_index,
            "from": follower_id,
            "conflict_index": conflict_index,
            "read_round": read_round,
        }

    @staticmethod
    def install_snapshot(term: int, leader_id: int, last_included_index: int,
                         last_included_term: int, state: Dict[str, Any]) -> Dict[str, Any]:
        """Sent instead of AppendEntries when the entries a follower needs are gone.

        The paper splits a snapshot over several chunked RPCs. This sends it whole,
        which is honest at the size these state machines reach and keeps the
        follower's side a single atomic step.
        """
        return {
            "rpc_type": "InstallSnapshot",
            "term": term,
            "leader_id": leader_id,
            "last_included_index": last_included_index,
            "last_included_term": last_included_term,
            "state": state,
        }

    @staticmethod
    def install_snapshot_response(term: int, follower_id: int, match_index: int) -> Dict[str, Any]:
        return {"rpc_type": "InstallSnapshotResponse", "term": term, "from": follower_id,
                "match_index": match_index}

    @staticmethod
    def encode(payload: Dict[str, Any]) -> bytes:
        return json.dumps(payload).encode("utf-8")

    @staticmethod
    def parse(data: bytes) -> Dict[str, Any]:
        """Deserializes incoming byte streams back into Python dictionaries."""
        return json.loads(data.decode("utf-8"))
