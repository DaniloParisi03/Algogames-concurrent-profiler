# AlgoGames — Concurrent Profiling Module

> **Thesis project** — University of Pisa, Department of Information Engineering  
> Bachelor's Degree in Computer Engineering  
> Academic Year 2024/2025  
> Author: **Danilo Parisi** | Supervisors: Prof. Antonio Virdis, Prof.ssa Laura Lemmi

---

## Table of Contents

1. [Project Overview](#1-project-overview)  
2. [Architecture](#2-architecture)  
3. [Prerequisites](#3-prerequisites)  
4. [Directory Structure](#4-directory-structure)  
5. [How to Run](#5-how-to-run)  
6. [JSON Data Formats](#6-json-data-formats)  
7. [Key Design Decisions](#7-key-design-decisions)  
8. [Call Graph Generation](#8-call-graph-generation)  

---

## 1. Project Overview

**AlgoGames** is a competitive gamification platform for algorithm coding, similar in spirit to LeetCode and Codewars. Instructors create *Challenges* with associated test cases; Participants submit C++ solutions that the platform then **profiles** automatically.

The entire AlgoGames system was designed from scratch in collaboration with a colleague. The colleague developed the **Repository Module** (the front-end/user interface), while this repository focuses on the backend **Concurrent Profiling Module**. In this project, the front-end's interaction is simulated/represented by the client utility [testClientSubmit.py](file:///c:/Users/paris/OneDrive%20-%20University%20of%20Pisa/Desktop/AlgoGames-Parisi/test/testClientSubmit.py), which submits tests to the profiling receiver.

Specifically, the profiling module:

- Receives a C++ source file and a set of test cases from the Repository Module.  
- Compiles the source with `g++`.  
- Runs each test case in **parallel**, pinned to a dedicated physical CPU core.  
- Measures **peak RSS memory** and **CPU execution time** for every run.  
- Writes a structured `result.json` back to the shared file system.  
- Optionally generates a **call graph** (via Valgrind + gprof2dot + Graphviz).

### Key Topics & Technologies

- **Concurrent Programming & Multiprocessing**: Orchestrating parallel profiling tasks using Python's `multiprocessing` library.
- **Resource Isolation & CPU Pinning**: Leveraging `psutil` to pin execution processes to specific physical CPU cores to eliminate process migration noise.
- **Performance Profiling**: Real-time tracking of peak memory usage (Resident Set Size - RSS) and portably measuring total CPU execution time (`user` + `system` time).
- **Gamification in Coding Education**: Providing metrics to classify solutions into best, average, and worst-case scenarios for competitive ranking.
- **Dynamic Code Analysis**: Generating interactive runtime call graphs using Valgrind (`callgrind`), `gprof2dot`, and Graphviz.
- **System Integration**: Socket programming over TCP using JSON payloads for communication between modules.

![System Diagram](documentation/images/Sys_diagramdrawio.png)

---

## 2. Architecture

```
┌─────────────────────────────────────────────────────────────┐
│  Repository Module (Client)                                 │
│  Sends:  testcase.json + codice.cpp  over TCP               │
└──────────────────────────┬──────────────────────────────────┘
                           │ TCP (port 1234)
                           ▼
┌─────────────────────────────────────────────────────────────┐
│  receiver.py  (TCP Server)                                  │
│  - Saves files to  ../json/<user>/<challenge>/              │
│  - Calls Scheduler.add_submission()                         │
└──────────────────────────┬──────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────┐
│  Scheduler  (mp.Process)                                    │
│                                                             │
│  ┌─────────────────┐    ┌───────────────────┐              │
│  │  _ready_tests   │    │   _free_cpus       │              │
│  │  JoinableQueue  │    │   JoinableQueue    │              │
│  └────────┬────────┘    └────────┬──────────┘              │
│           │  get()               │  get() / put()           │
│           ▼                      ▼                          │
│     spawn  _profiling_process  per test case                │
└──────────────────────────┬──────────────────────────────────┘
                           │  writes
                           ▼
              ../json/<user>/<challenge>/result.json
```

### Core Classes (`scheduler.py`)

| Class | Role |
|---|---|
| `PPCode` | Metadata for a submitted source file (paths, keys, test-case count) |
| `TestCaseProcess` | A single test case queued for profiling (input, expected output, group) |
| `TestCaseResult` | The profiling result of one run (output, memory MiB, CPU seconds, error) |
| `Scheduler` | `mp.Process` subclass; orchestrates compilation, queuing, and dispatch |

### Module-level functions

| Function | Role |
|---|---|
| `_profiling_process(...)` | Worker executed per-core; runs the executable, polls psutil, records results |
| `write_user_result(...)` | Serialises all results for a submission to `result.json` (atomic write) |

---

## 3. Prerequisites

### System packages
```bash
# Linux (Debian/Ubuntu)
sudo apt install g++ valgrind graphviz
```

### Python ≥ 3.10
```bash
pip install psutil gprof2dot
```

> **Windows note:** `cpu_affinity` pinning is supported on Windows via psutil, but Valgrind-based call graphs require a Linux/WSL environment.

---

## 4. Directory Structure

```
AlgoGames-Parisi/
├── include/
│   ├── scheduler.py          # Core Scheduler + profiling logic
│   └── receiver.py           # TCP server entry point
├── json/
│   └── <username>/
│       └── <challenge_id>/
│           ├── codice.cpp    # Submitted source (saved by receiver)
│           ├── testcase.json # Test-case payload (saved by receiver)
│           ├── codice.out    # Compiled executable (generated at runtime)
│           └── result.json   # Profiling results (generated at runtime)
├── test/
│   ├── codice.cpp            # Example C++ submission for manual testing
│   ├── testcase.json         # Example test-case payload
│   └── testClientSubmit.py   # TCP test client that sends testcase.json
└── documentation/
    ├── main.tex              # LaTeX root document
    └── capitoli/             # Thesis chapters (translated to English)
```

---

## 5. How to Run

### 5a. Start the server

```bash
# From the project root
cd include
python receiver.py
```

The server binds to `socket.gethostname():1234` and starts the Scheduler process automatically.

### 5b. Submit a test (test client)

Place `codice.cpp` and `testcase.json` in the `test/` directory, then:

```bash
cd test
python testClientSubmit.py
```

The client sends `testcase.json` to the server. Press `n` to keep sending, `y` to exit.

### 5c. Standalone Scheduler (no server)

You can run the Scheduler directly for a quick end-to-end test:

```bash
cd include
python scheduler.py
```

This executes the `__main__` block which submits three pre-configured challenges for `user0`.

### 5d. Expected output

After profiling completes, inspect:

```
json/user0/<challenge_id>/result.json
```

---

## 6. JSON Data Formats

### `testcase.json`

The first element is a metadata header; subsequent elements are individual test cases.

```json
[
    {
        "id_challenge": "ABC1",
        "username": "user0",
        "language": "cpp"
    },
    {
        "id": "1",
        "group": "easy",
        "input": [3, 1, 4, 1, 5],
        "output": [1, 1, 3, 4, 5]
    }
]
```

### `result.json`

```json
{
    "resultList": [
        {
            "idTest": 1,
            "validity": true,
            "error": null,
            "output": "1 1 3 4 5",
            "expectedOutput": "1 1 3 4 5",
            "group": "easy",
            "stats": {
                "usedMemory": 115.02,
                "executionTime": "0.000254"
            }
        }
    ],
    "valid": true
}
```

| Field | Type | Description |
|---|---|---|
| `validity` | bool | `true` if `output == expectedOutput` |
| `error` | string \| null | Error message if the process crashed |
| `usedMemory` | float | Peak RSS in **MiB** |
| `executionTime` | string | `user + system` CPU time in **seconds** |
| `valid` | bool | `true` only if **all** test cases pass |

---

## 7. Key Design Decisions

### CPU Pinning for Fair Measurement

Each `_profiling_process` pins itself to a single physical core via `psutil.Process().cpu_affinity([core_id])`. This prevents the OS scheduler from migrating the process between cores during measurement, eliminating cache-miss and TLB-flush noise that would otherwise make timing results incomparable across submissions.

### Queue-Based Backpressure

The `_free_cpus` `JoinableQueue` acts as a semaphore over the number of physical cores. The Scheduler **blocks** on `_free_cpus.get()` whenever all cores are busy, providing natural backpressure without busy-waiting. Once a profiling process finishes, it calls `free_cpus.put(core_id)` to release the core.

### Atomic JSON Writes

All JSON output is written to a `.tmp` file first and then atomically renamed with `os.replace()`. This prevents the Repository from reading a partially-written result file.

### STOP_SENTINEL Graceful Shutdown

Calling `scheduler.stop()` enqueues the string `"__STOP__"` into `_ready_tests`. The run loop treats this as a termination signal, cleans up its local dicts, and exits.

---

## 8. Call Graph Generation

For any compiled C++ submission, a call graph can be generated with:

```bash
# 1. Recompile with debug symbols
g++ -g -o main codice.cpp

# 2. Profile with valgrind/callgrind
valgrind --tool=callgrind ./main

# 3. Convert to PNG
gprof2dot -f callgrind callgrind.out.<PID> | dot -Tpng -o callgraph.png
```

Each node in the resulting graph shows the **function name** and the **percentage of total execution time** spent inside it. Directed edges represent caller→callee relationships.

> ⚠️ Call graphs can become very large when third-party libraries are linked. Consider filtering with `gprof2dot --node-thres=1.0` to suppress nodes below 1% of total time.
