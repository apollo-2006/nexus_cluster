class StateMachine:
    # initialize the distributed log and key-value store
    def __init__(self):
        self.log = []
        self.commit_index = 0
        self.kv_store = {}

    # append uncommitted entries to the log
    def append_entry(self, term: int, command: str, key: str, value: str) -> int:
        """
        Appends an entry and returns its Raft log index.

        Indices here are 1-based, matching the paper and matching what
        apply_commits expects. Returning the 0-based list position instead meant
        that feeding this return value straight back into apply_commits left the
        most recent entry permanently uncommitted.
        """
        entry = {"term": term, "cmd": command, "key": key, "val": value}
        self.log.append(entry)
        return len(self.log)

    # apply committed log entries to the actual database state
    def apply_commits(self, new_commit_index: int):
        while self.commit_index < new_commit_index:
            self.commit_index += 1
            entry = self.log[self.commit_index - 1]

            if entry["cmd"] == "SET":
                self.kv_store[entry["key"]] = entry["val"]

        print(f"state machine updated. current state: {self.kv_store}")