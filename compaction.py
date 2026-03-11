#!/usr/bin/env python3
"""LSM-tree compaction — merge sorted runs to reduce read amplification.

One file. Zero deps. Does one thing well.

Implements leveled compaction (LevelDB/RocksDB style) and size-tiered
compaction (Cassandra style) strategies.
"""
import sys, random, time
from collections import defaultdict

class SortedRun:
    """An immutable sorted run of key-value pairs (simulates an SSTable)."""
    def __init__(self, entries, level=0):
        self.entries = sorted(entries)  # [(key, value, timestamp)]
        self.level = level
        self.size = len(entries)
        self.min_key = entries[0][0] if entries else None
        self.max_key = entries[-1][0] if entries else None

    def overlaps(self, other):
        if not self.entries or not other.entries:
            return False
        return self.min_key <= other.max_key and other.min_key <= self.max_key

    def __repr__(self):
        return f"Run(L{self.level}, {self.size} keys, [{self.min_key}..{self.max_key}])"

def merge_runs(runs):
    """Merge multiple sorted runs, keeping latest version of each key."""
    all_entries = []
    for run in runs:
        all_entries.extend(run.entries)
    # Sort by key, then by timestamp descending (latest first)
    all_entries.sort(key=lambda e: (e[0], -e[2]))
    # Deduplicate: keep latest version
    result = []
    last_key = None
    for key, val, ts in all_entries:
        if key != last_key:
            if val != '__TOMBSTONE__':
                result.append((key, val, ts))
            last_key = key
    return result

class LeveledCompaction:
    """LevelDB/RocksDB-style leveled compaction."""
    def __init__(self, level_ratio=10, l0_threshold=4):
        self.levels = defaultdict(list)  # level -> [SortedRun]
        self.ratio = level_ratio
        self.l0_threshold = l0_threshold
        self.level_max_size = {0: l0_threshold}  # level -> max runs/size
        self.compactions = 0

    def add_run(self, run):
        self.levels[0].append(run)
        self._maybe_compact()

    def _maybe_compact(self):
        # L0 compaction: merge all L0 runs into L1
        if len(self.levels[0]) >= self.l0_threshold:
            self._compact_level(0)
        # Check other levels
        for level in range(1, max(self.levels.keys() or [0]) + 1):
            max_runs = self.ratio ** level
            if len(self.levels[level]) > max_runs:
                self._compact_level(level)

    def _compact_level(self, level):
        runs_to_compact = self.levels[level]
        # Find overlapping runs in next level
        next_level = level + 1
        overlapping = []
        remaining = []
        for run in self.levels.get(next_level, []):
            if any(r.overlaps(run) for r in runs_to_compact):
                overlapping.append(run)
            else:
                remaining.append(run)
        merged = merge_runs(runs_to_compact + overlapping)
        # Split merged result into runs of ~100 entries
        chunk_size = max(100, len(merged) // 10)
        new_runs = []
        for i in range(0, len(merged), chunk_size):
            chunk = merged[i:i + chunk_size]
            if chunk:
                new_runs.append(SortedRun(chunk, next_level))
        self.levels[level] = []
        self.levels[next_level] = remaining + new_runs
        self.compactions += 1

    def stats(self):
        lines = [f"Compactions: {self.compactions}"]
        for level in sorted(self.levels.keys()):
            runs = self.levels[level]
            total = sum(r.size for r in runs)
            lines.append(f"  L{level}: {len(runs)} runs, {total} keys")
        return "\n".join(lines)

class SizeTieredCompaction:
    """Cassandra-style size-tiered compaction."""
    def __init__(self, min_threshold=4, bucket_ratio=1.5):
        self.runs = []
        self.min_threshold = min_threshold
        self.bucket_ratio = bucket_ratio
        self.compactions = 0

    def add_run(self, run):
        self.runs.append(run)
        self._maybe_compact()

    def _maybe_compact(self):
        buckets = self._bucket_runs()
        for bucket in buckets:
            if len(bucket) >= self.min_threshold:
                merged = merge_runs(bucket)
                for r in bucket:
                    self.runs.remove(r)
                if merged:
                    self.runs.append(SortedRun(merged, 0))
                self.compactions += 1
                return

    def _bucket_runs(self):
        sorted_runs = sorted(self.runs, key=lambda r: r.size)
        buckets = []
        current = []
        for run in sorted_runs:
            if not current or run.size <= current[0].size * self.bucket_ratio:
                current.append(run)
            else:
                if current:
                    buckets.append(current)
                current = [run]
        if current:
            buckets.append(current)
        return buckets

def main():
    print("=== Leveled Compaction ===")
    lc = LeveledCompaction(level_ratio=4, l0_threshold=4)
    ts = 0
    for batch in range(20):
        entries = [(f"k-{random.randint(0,999):04d}", f"v-{ts}", ts) for _ in range(50)]
        ts += 1
        lc.add_run(SortedRun(entries, 0))
    print(lc.stats())

    print("\n=== Size-Tiered Compaction ===")
    stc = SizeTieredCompaction(min_threshold=4)
    ts = 0
    for batch in range(20):
        entries = [(f"k-{random.randint(0,999):04d}", f"v-{ts}", ts) for _ in range(50)]
        ts += 1
        stc.add_run(SortedRun(entries, 0))
    print(f"Compactions: {stc.compactions}")
    print(f"Runs: {len(stc.runs)}, total keys: {sum(r.size for r in stc.runs)}")

if __name__ == "__main__":
    random.seed(42)
    main()
