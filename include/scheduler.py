"""
@file scheduler.py
@brief Concurrent profiling scheduler for the AlgoGames platform.

This module implements the core Scheduler process that manages the parallel
execution and performance profiling of participant-submitted C++ code against
a set of test cases. It uses Python's multiprocessing library to run each
test case in isolation on a dedicated physical CPU core, ensuring that
measurements of execution time and memory usage are not contaminated by
competing processes.
"""

from subprocess import PIPE, run, CalledProcessError
from datetime import datetime
from dataclasses import dataclass
from typing import Dict, List, Tuple
import multiprocessing as mp
import json
import os
import psutil
import time

# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------

@dataclass()
class PPCode:
    """
    @brief Models a participant's submitted code for a specific challenge.

    Holds metadata about the submission (username, challenge ID, number of
    test cases, and the source file name) and exposes computed path helpers
    as properties.
    """
    username: str
    id_challenge: str
    num_tc: int
    cod_file_name: str

    @property
    def key(self) -> Tuple[str, str]:
        """@brief Returns a unique (challenge_id, username) key for indexing."""
        return (self.id_challenge, self.username)

    @property
    def folder_path(self) -> str:
        """@brief Returns the base directory for this submission's files."""
        return f"../json/{self.username}/{self.id_challenge}"

    @property
    def src_path(self) -> str:
        """@brief Returns the full path to the C++ source file."""
        return os.path.join(self.folder_path, self.cod_file_name)

    @property
    def exe_path(self) -> str:
        """@brief Returns the full path to the compiled executable."""
        return os.path.join(self.folder_path, "codice.out")

    @property
    def key_id(self) -> Tuple[str, str]:
        """@brief Returns a (username, challenge_id) key variant."""
        return (self.username, self.id_challenge)

    def save_tc_num(self, x: int) -> None:
        """@brief Updates the total number of test cases to profile."""
        self.num_tc = x


@dataclass
class TestCaseProcess:
    """
    @brief Represents a single test case to be profiled for a given PPCode.

    Contains the test input, the expected output, the difficulty group, and
    a reference back to the PPCode it belongs to.
    """
    id: int
    input_val: List[str]
    expected_out: str | int
    group: str | None
    time_request: float   # Unix timestamp of when this profiling was requested
    code: PPCode


@dataclass
class TestCaseResult:
    """
    @brief Stores the profiling results for a single test case execution.

    Captures the actual code output, the expected output, peak RSS memory
    usage (in MiB), total CPU execution time (in seconds), and any error
    message encountered during profiling.
    """
    id: int
    code_output: int | str
    expected_out: int | str
    group: str | int | None
    used_memory: float      # Peak RSS memory in MiB
    execution_time: float   # Total CPU time (user + system) in seconds
    error: str | None


# ---------------------------------------------------------------------------
# Module-level shared state
# ---------------------------------------------------------------------------

manager = mp.Manager()
STOP_SENTINEL = "__STOP__"


# ---------------------------------------------------------------------------
# Scheduler class
# ---------------------------------------------------------------------------

class Scheduler(mp.Process):
    """
    @brief Main scheduling process that orchestrates concurrent code profiling.

    Inherits from multiprocessing.Process so it runs as a fully independent
    OS process. It maintains two JoinableQueues:
      - _ready_tests: test cases waiting to be dispatched.
      - _free_cpus:   indices of currently idle physical CPU cores.

    When a test case is dequeued and a free core is available, the Scheduler
    spawns a dedicated child process (_profiling_process) pinned to that core.
    """

    def __init__(self):
        super().__init__()

        # Queue of TestCaseProcess items waiting to be scheduled.
        self._ready_tests: mp.JoinableQueue[TestCaseProcess] = mp.JoinableQueue()

        # Queue of available physical CPU core indices.
        self._free_cpus: mp.JoinableQueue[int] = mp.JoinableQueue()

        # Shared dict: key -> List[TestCaseResult dicts] for all completed runs.
        self._result_list = manager.dict()

        # Shared dict: key -> PPCode.__dict__ for submitted codes.
        self._codes = manager.dict()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def start(self) -> None:
        """@brief Starts the Scheduler as a separate OS process."""
        super().start()

    def add_submission(self, pp_data: Dict[str, str]) -> None:
        """
        @brief Accepts a new code submission, compiles it, and enqueues its test cases.

        @param pp_data  A dict with keys: 'username', 'id_challenge', 'file_name'.

        The method compiles the C++ source with g++. On failure it writes a
        compilation-error result.json and returns early. On success it loads
        all test cases from testcase.json and enqueues them for profiling.
        """
        code = PPCode(
            pp_data["username"],
            pp_data["id_challenge"],
            0,
            pp_data["file_name"],
        )

        if not self._compile_cpp(code):
            return

        self._result_list[code.key] = manager.list()
        self._load_test_cases(code)
        self._codes[code.key] = code.__dict__

    def stop(self) -> None:
        """
        @brief Signals the Scheduler's run loop to exit cleanly.

        Enqueues the STOP_SENTINEL value so that the blocking get() in run()
        unblocks and the process terminates gracefully.
        """
        self._ready_tests.put(STOP_SENTINEL)

    # ------------------------------------------------------------------
    # Internal run loop
    # ------------------------------------------------------------------

    def run(self) -> None:
        """
        @brief Main event loop executed in the Scheduler's OS process.

        Initialises the free-CPU queue with one entry per physical core, then
        enters a blocking loop: for each dequeued TestCaseProcess it acquires
        a free core and spawns a _profiling_process child.  The loop exits
        upon receiving STOP_SENTINEL.
        """
        n_cpu = psutil.cpu_count(logical=False) or 1
        for i in range(n_cpu):
            self._free_cpus.put(i)

        # running_procs:  key -> [(core_id, TestCaseProcess), ...]
        running_procs: Dict[Tuple[str, str], List[Tuple[int, TestCaseProcess]]] = {}
        # finished_procs: key -> [TestCaseResult, ...]
        finished_procs: Dict[Tuple[str, str], List[TestCaseResult]] = {}

        while True:
            if self._ready_tests.qsize() == 0:
                print("Waiting for test cases...\n")

            item = self._ready_tests.get()

            if item == STOP_SENTINEL:
                # Clean up and exit
                del running_procs
                del finished_procs
                break

            key = item.code.key

            if key not in running_procs:
                running_procs[key] = manager.list()

            if key not in finished_procs:
                finished_procs[key] = manager.list()

            if self._free_cpus.qsize() == 0:
                print("Waiting for a free CPU core...\n")

            core = self._free_cpus.get()

            if isinstance(item, TestCaseProcess):
                running_procs[key].append((core, item))

                p = mp.Process(
                    target=_profiling_process,
                    args=(
                        item,
                        core,
                        self._result_list,
                        self._free_cpus,
                        running_procs[key],
                        finished_procs[key],
                    ),
                )
                p.start()

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _load_test_cases(self, code: PPCode) -> None:
        """
        @brief Reads testcase.json and enqueues every test case into _ready_tests.

        @param code  The PPCode whose folder contains testcase.json.

        The first element of the JSON array is a metadata header and is
        skipped; subsequent elements are each converted to TestCaseProcess
        instances and placed into the scheduling queue.
        """
        testcase_path = os.path.join(code.folder_path, "testcase.json")

        try:
            with open(testcase_path, "r", encoding="utf-8") as file:
                data = json.load(file)
        except FileNotFoundError:
            print(f"Error: file '{testcase_path}' not found.")
            return
        except json.JSONDecodeError as e:
            print(f"Error parsing JSON: {e}")
            return

        code.num_tc = len(data) - 1
        for tc_id, test_info in enumerate(data[1:], start=1):
            try:
                tc_elem = TestCaseProcess(
                    tc_id,
                    test_info["input"],
                    test_info["output"],
                    test_info["group"],
                    time.time(),
                    code,
                )
                self._ready_tests.put(tc_elem)
            except KeyError as e:
                print(f"Missing key in test case {tc_id}: {e}")
                continue

    def _compile_cpp(self, code: PPCode) -> bool:
        """
        @brief Compiles the participant's C++ source file using g++.

        @param code  The PPCode describing which file to compile.
        @return True on success; False on compilation failure.

        Uses C++17 standard. On failure the compilation error message is
        written to result.json via _write_compilation_error().
        """
        try:
            run(
                f"g++ -std=c++17 -o '{code.exe_path}' '{code.src_path}'",
                shell=True,
                check=True,
            )
            return True
        except CalledProcessError as e:
            self._write_compilation_error(code, str(e))
            return False

    def _write_json(self, path: str, result: dict) -> None:
        """
        @brief Atomically writes a dict to a JSON file via a temp file.

        @param path    Destination file path.
        @param result  Python dict to serialise as JSON.

        Writes to a .tmp file first, then replaces the target atomically to
        avoid leaving a partially-written file on disk.
        """
        tmp = f"{path}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(result, f, indent=4, ensure_ascii=False)
        os.replace(tmp, path)

    def _write_compilation_error(self, code: PPCode, error_msg: str) -> None:
        """
        @brief Writes a result.json indicating a compilation failure.

        @param code       The PPCode that failed to compile.
        @param error_msg  The error string returned by g++.
        """
        result_element = {
            "resultList": [],
            "valid": False,
            "error": error_msg,
        }
        self._write_json(
            os.path.join(code.folder_path, "result.json"),
            result_element,
        )

    def _write_result_json(
        self,
        username: str,
        challenge: str,
        results: List[TestCaseResult],
    ) -> None:
        """
        @brief Serialises all test-case results to result.json.

        @param username   Participant's username (used to locate the folder).
        @param challenge  Challenge ID.
        @param results    Ordered list of TestCaseResult dicts from _result_list.

        Results are sorted by ID before writing. The top-level 'valid' flag
        is True only if every test case produced the correct output.
        """
        sorted_results = sorted(results, key=lambda x: x["id"])
        result_list = []
        valid = True

        for tc in sorted_results:
            validity_cond = str(tc["code_output"]) == str(tc["expected_out"])
            result_list.append(
                {
                    "idTest": tc["id"],
                    "validity": validity_cond,
                    "error": tc.get("error") or None,
                    "output": tc["code_output"],
                    "expectedOutput": str(tc["expected_out"]),
                    "group": tc["group"],
                    "stats": {
                        "usedMemory": tc["used_memory"],
                        "executionTime": f"{tc['execution_time']:.6f}",
                    },
                }
            )
            valid &= validity_cond

        result_element = {"resultList": result_list, "valid": valid}
        folder = f"../json/{username}/{challenge}"
        os.makedirs(folder, exist_ok=True)
        self._write_json(os.path.join(folder, "result.json"), result_element)

    def print_running_procs(
        self,
        running_procs: Dict[Tuple[str, str], List[Tuple[int, TestCaseProcess, mp.Process]]],
    ) -> None:
        """
        @brief Pretty-prints the currently running profiling processes (for debugging).

        @param running_procs  The internal running-processes dict from run().
        """
        if not running_procs:
            print("No processes currently running.")
            return

        for (username, challenge_id), proc_list in running_procs.items():
            print(f"\nChallenge: {challenge_id}, User: {username}")
            print("-" * 60)
            for core, tc, proc in proc_list:
                status = "alive" if proc.is_alive() else f"exit={proc.exitcode}"
                print(f"  Core        : {core}")
                print(f"  PID         : {proc.pid}")
                print(f"  Status      : {status}")
                print(f"  TestCase ID : {tc.id}")
                print(f"  Input       : {tc.input_val}")
                print(f"  Expected    : {tc.expected_out}")
                print(f"  Group       : {tc.group}")
                print(f"  Requested   : {tc.time_request}")


# ---------------------------------------------------------------------------
# Module-level helpers
# ---------------------------------------------------------------------------

def write_user_result(folder: str, results: List[TestCaseResult]) -> None:
    """
    @brief Module-level function to write profiling results to result.json.

    @param folder   Directory path where result.json should be written.
    @param results  List of TestCaseResult dicts collected from the shared manager dict.

    Results are sorted by their 'id' field before serialisation. The
    top-level 'valid' flag is set to True only when every test case passes.
    Uses an atomic write (temp file + os.replace) to prevent data corruption.
    """
    sorted_results = sorted(results, key=lambda x: x["id"])
    result_list = []
    valid = True

    for tc in sorted_results:
        validity_cond = str(tc["code_output"]) == str(tc["expected_out"])
        result_list.append(
            {
                "idTest": tc["id"],
                "validity": validity_cond,
                "error": tc.get("error") or None,
                "output": tc["code_output"],
                "expectedOutput": str(tc["expected_out"]),
                "group": tc["group"],
                "stats": {
                    "usedMemory": tc["used_memory"],
                    "executionTime": f"{tc['execution_time']:.6f}",
                },
            }
        )
        valid &= validity_cond

    result_element = {"resultList": result_list, "valid": valid}
    os.makedirs(folder, exist_ok=True)

    path_to_result = os.path.join(folder, "result.json")
    tmp = f"{path_to_result}.tmp"

    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(result_element, f, indent=4, ensure_ascii=False)

    os.replace(tmp, path_to_result)


def _profiling_process(
    task: TestCaseProcess,
    core_id: int,
    result_q: dict,
    free_cpus: mp.JoinableQueue,
    running_list: List[Tuple[int, TestCaseProcess]],
    finished_list: List[TestCaseProcess],
) -> None:
    """
    @brief Worker function executed in a dedicated child process for code profiling.

    @param task          The TestCaseProcess containing input data and code metadata.
    @param core_id       The physical CPU core index to pin this process to.
    @param result_q      Shared manager dict where results are accumulated.
    @param free_cpus     Queue to return core_id to after profiling completes.
    @param running_list  Shared manager list of currently running (core, task) pairs.
    @param finished_list Shared manager list of completed TestCaseProcess entries.

    The function:
      1. Pins itself to the specified CPU core via cpu_affinity (best-effort).
      2. Launches the participant's compiled executable as a subprocess, feeding
         all input values on stdin.
      3. Polls the subprocess in a tight loop, sampling peak RSS memory and
         accumulating CPU times via psutil.
      4. On completion, constructs a TestCaseResult and appends it to result_q.
      5. If all test cases for the submission are finished, writes result.json.
      6. Returns core_id to the free_cpus queue.
    """
    try:
        # Pin this worker process to a single physical core to isolate measurements.
        try:
            psutil.Process().cpu_affinity([core_id])
        except Exception:
            pass  # cpu_affinity is not available on all platforms

        input_str = " ".join(map(str, task.input_val)) + "\n"
        proc = psutil.Popen(
            [task.code.exe_path],
            stdout=PIPE,
            stdin=PIPE,
            stderr=PIPE,
            text=True,
        )

        # Feed input and close stdin so the child process can start reading.
        proc.stdin.write(input_str)
        proc.stdin.flush()
        proc.stdin.close()

        max_mem = 0
        time_stat = proc.cpu_times()

        # Polling loop: sample memory and CPU time until the process finishes.
        while True:
            time.sleep(1e-4)  # Short sleep to allow the process to start

            if proc.poll() is not None:
                break

            try:
                mem_sample = proc.memory_info().rss
                if mem_sample:
                    max_mem = max(mem_sample, max_mem)
                time_stat = proc.cpu_times()
            except psutil.Error:
                pass

        # Read the full stdout output (not just the first line).
        output = proc.stdout.read().strip() if proc.stdout else ""

        if proc.stdout:
            proc.stdout.close()
        if proc.stderr:
            proc.stderr.close()

        # Use user+system CPU time for a platform-independent execution time metric.
        total_time = time_stat.user + time_stat.system

        res = TestCaseResult(
            id=task.id,
            code_output=output,
            expected_out=task.expected_out,
            group=task.group,
            used_memory=max_mem / (1024 * 1024),  # Convert bytes to MiB
            execution_time=float(f"{total_time:.6f}"),
            error=None,
        )

    except Exception as e:
        res = TestCaseResult(
            id=task.id,
            code_output="Null",
            expected_out=task.expected_out,
            group=task.group,
            used_memory=0.0,
            execution_time=0.0,
            error=str(e),
        )

    profiling_key = task.code.key
    result_q[profiling_key].append(res.__dict__)

    running_list.remove((core_id, task))
    finished_list.append(res)

    # Once all test cases for this submission are done, write the final result file.
    if len(finished_list) == task.code.num_tc:
        write_user_result(task.code.folder_path, result_q[profiling_key])
        del running_list
        del finished_list
        del result_q[profiling_key]

    # Return the CPU core to the free pool for the next task.
    free_cpus.put(core_id)


# ---------------------------------------------------------------------------
# Standalone entry point (for testing)
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    s = Scheduler()
    s.start()

    s.add_submission({"username": "user0", "id_challenge": "ABC2", "file_name": "codice.cpp"})
    time.sleep(1)
    s.add_submission({"username": "user0", "id_challenge": "ABC1", "file_name": "codice.cpp"})
    time.sleep(3)
    s.add_submission({"username": "user0", "id_challenge": "ABC3", "file_name": "codice.cpp"})

    try:
        s.join()
    except KeyboardInterrupt:
        s.stop()
        s.join()
