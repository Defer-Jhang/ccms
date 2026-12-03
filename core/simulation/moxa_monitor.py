import socket
import logging
from datetime import datetime

logging.basicConfig(
    filename="moxa_syslog.log",
    level=logging.INFO,
    format="%(asctime)s %(message)s",
    encoding="utf-8"
)

def start_syslog_server():
    """Receive and store Syslog messages over UDP."""
    try:
        server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        server.bind(("0.0.0.0", 514))
        print("Syslog Server listening on UDP 514")

        while True:
            try:
                data, addr = server.recvfrom(65535)
                message = data.decode("utf-8", errors="replace")
                logging.info("[%s] %s", addr[0], message)
                print(f"{datetime.now()} [{addr[0]}] {message}")
            except Exception:
                logging.exception("Failed to process Syslog message")
    except Exception:
        logging.exception("Failed to start Syslog Server")

if __name__ == "__main__":
    start_syslog_server()