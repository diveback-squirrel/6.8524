# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is an implementation of the **MIT 6.5840 Distributed Systems** course labs, written in Go 1.22. It covers MapReduce, a simple Key-Value store, the Raft consensus algorithm, a replicated Key-Value store (KVRaft), and a sharded Key-Value store (ShardKV).

## Commands

All commands are run from `src/`:

```bash
# Run all tests for a lab
cd src && make mr          # Lab 1: MapReduce
cd src && make kvsrv1      # Lab 2: Simple KV Store
cd src && make lock1       # Lab 2: Lock tests
cd src && make raft1       # Lab 3: Raft consensus
cd src && make rsm1        # Lab 4: Replicated state machine
cd src && make kvraft1     # Lab 4: Replicated KV Store
cd src && make shardkv     # Lab 5: Sharded KV Store

# Run a single test (use -run flag)
cd src && make RUN="-run TestWc" mr
cd src && make RUN="-run TestBasicAgree3B" raft1

# Build only (without running tests)
cd src && make mr-build
cd src && make raft1-build
cd src && make kvraft1-build

# Use alternative Raft implementation
cd src && make RAFT=--raft-state-machine kvraft1

# Build submission tarball (run from repo root)
make lab1    # Creates lab1-handin.tar.gz
make lab2
make lab3a / lab3b / lab3c / lab3d
make lab4a / lab4b / lab4c
make lab5a / lab5b / lab5c
```

Tests run with `-race` (race detector) enabled by default.

## Architecture

### Core Infrastructure (do not modify)

- **`src/labrpc/`** — Simulated RPC network. Supports message loss, delay, reordering, and disconnect. All inter-node communication in tests goes through this.
- **`src/labgob/`** — Serialization library. Validates that RPC messages don't contain unexported fields or program-internal references.
- **`src/tester1/`** — Test harness infrastructure: manages server clusters, fault injection, daemon processes, and state persistence.
- **`src/raftapi/`** — Defines the `Raft` interface that `raft1` must implement. Includes `ApplyMsg` struct for committed log entries.
- **`src/kvtest1/`** — KV test harness with linearizability checking via `porcupine`.
- **`src/models1/`** — Consistency model definitions used by `porcupine`.

### Lab Implementations (student code)

| Directory | Lab | Description |
|-----------|-----|-------------|
| `src/mr/` | 1 | MapReduce coordinator and worker |
| `src/mrapps/` | 1 | MapReduce application plugins (compiled as `.so`) |
| `src/kvsrv1/` | 2 | Simple KV server with version-based deduplication |
| `src/raft1/` | 3 | Raft consensus: leader election, log replication, snapshots |
| `src/kvraft1/` | 4 | KV store built on Raft; includes `rsm/` for state machine layer |
| `src/shardkv1/` | 5 | Sharded KV store; includes `shardcfg/`, `shardctrler/`, `shardgrp/` |

### Key Architectural Relationships

- `raft1` implements the `raftapi.Raft` interface. Tests interact only through that interface.
- `kvraft1` wraps a Raft instance to provide linearizable Get/Put/Append. Committed Raft entries arrive via the `applyCh` channel as `raftapi.ApplyMsg`.
- `shardkv1` builds on the same Raft/KV patterns but partitions keys across shard groups. `shardctrler` manages shard-to-group assignments; `shardgrp` handles per-group KV logic with Raft underneath.
- MapReduce uses OS-level processes and a filesystem (or in-memory simulation) for intermediate files; coordinator and workers communicate via standard net/rpc over Unix sockets.

### Data Flow: KVRaft

```
Client → RPC → KVServer.Get/Put/Append
                  ↓ raft.Start(op)
              Raft consensus (replicated log)
                  ↓ applyCh (ApplyMsg)
              KVServer apply loop → state machine
                  ↓
              wake waiting RPC handler → respond to client
```

### Snapshot / Log Compaction

`raft1` supports `Snapshot(index, snapshot []byte)` and `InstallSnapshot` RPC. The persister stores both Raft state and the latest snapshot. `kvraft1` and `shardgrp` must call `Snapshot` when the Raft log grows too large and restore state from `persister.ReadSnapshot()` on restart.
