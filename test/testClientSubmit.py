import socket
import json

def main():
    host = socket.gethostname()
    port = 1234

    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.connect((host, port))
    except socket.error as err:
        print(f"Socket error: {err}")
        return

    # Read the testcase file once before entering the send loop.
    with open("testcase.json", "r") as f:
        data = f.read()

    print(data)

    while True:
        s.send(data.encode("utf-8"))

        ans = input("Exit? (y/n): ")
        if ans.lower() == "y":
            break

    s.close()


if __name__ == "__main__":
    main()
