"""
@file receiver.py
@brief TCP server that receives code submissions and dispatches them to the Scheduler.

This module implements a multi-threaded TCP server. Each client connection is
handled in a dedicated thread. The handler saves the received JSON payload
(which contains the test-case metadata and the code file) to disk, then
forwards the submission to the Scheduler process via add_submission().
"""

import os
import json
import socket
import threading
from scheduler import Scheduler

lock_serv = threading.Lock()
sched = Scheduler()


def handle_client(client_sock: socket.socket) -> None:
    """
    @brief Handles a single client connection end-to-end.

    @param client_sock  The connected client socket.

    Reads the full JSON payload from the client, saves the test-case file to
    disk, and enqueues the submission with the Scheduler. The server lock
    ensures that only one submission is processed at a time (preventing
    race conditions on shared file-system paths).
    """

    def _save_json(username: str, id_challenge: str, info: dict) -> None:
        """
        @brief Persists the received testcase.json to the appropriate folder.

        @param username      Participant's username (used to build the folder path).
        @param id_challenge  Challenge ID (used to build the folder path).
        @param info          The full parsed JSON payload to write.
        """
        user_challenge_folder = f"../json/{username}/{id_challenge}"

        if not os.path.isdir(user_challenge_folder):
            os.makedirs(user_challenge_folder, exist_ok=True)

        with open(os.path.join(user_challenge_folder, "testcase.json"), "w", encoding="utf-8") as f:
            f.write(json.dumps(info, indent=4))

    max_chunk_size = 1024
    buffer = b""

    # Use a context manager on the lock to guarantee release even on exceptions.
    with lock_serv:
        while True:
            data = client_sock.recv(max_chunk_size)
            if not data:
                break
            buffer += data

        json_payload = json.loads(buffer.decode("utf-8"))

        print("--- Connection closed ---")

        code_info = json_payload[0]

        _save_json(code_info["username"], code_info["id_challenge"], json_payload)

        pp_data = {
            "username": code_info["username"],
            "id_challenge": code_info["id_challenge"],
            "file_name": "codice.cpp",
        }

        sched.add_submission(pp_data)

    client_sock.close()


def main() -> None:
    """
    @brief Entry point: starts the TCP server and the Scheduler process.

    Binds to port 1234 on the local hostname and listens for incoming
    connections. Each accepted connection is dispatched to handle_client()
    running in a new daemon thread. Cleans up gracefully on KeyboardInterrupt.
    """
    host = socket.gethostname()
    port = 1234

    serv_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    serv_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    serv_sock.bind((host, port))
    serv_sock.listen(10)

    print(f"Server listening on {host}:{port} ...")

    sched.start()

    try:
        while True:
            client_sock, c_addr = serv_sock.accept()
            print(f"New connection from: {c_addr[0]}:{c_addr[1]}")
            t = threading.Thread(target=handle_client, args=(client_sock,), daemon=True)
            t.start()

    except KeyboardInterrupt:
        print("Shutting down server...")
    finally:
        sched.stop()
        sched.join()
        serv_sock.close()


if __name__ == "__main__":
    main()
