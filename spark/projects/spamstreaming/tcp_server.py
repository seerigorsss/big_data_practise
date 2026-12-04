# -*- coding: utf-8 -*-

import socket
from time import sleep
import click


SERVER_HOST = "localhost"
SERVER_PORT = 9999
SERVER_WAIT_FOR_CONNECTION = 10
MESSAGE_DELAY = 4


def get_file_line(file_path):
    """Read a file line by line"""
    with open(file_path, "r") as f:
        for line in f:
            yield line.strip()


@click.command()
@click.option("-h", "--host", default=SERVER_HOST, help="Server host.")
@click.option("-p", "--port", default=SERVER_PORT, help="Server port.")
@click.option("-f", "--file", help="File to send.")
@click.option("-d", "--delay", default=MESSAGE_DELAY, type=float, help="Delay between messages (seconds, may be fractional).")
def main(host, port, file, delay):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server_socket:
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((host, port))
        server_socket.listen()
        while True:
            client_socket = None
            try:
                server_socket.settimeout(SERVER_WAIT_FOR_CONNECTION)
                client_socket, client_address = server_socket.accept()
                server_socket.settimeout(None)
                for indx, message in enumerate(get_file_line(file)):
                    client_socket.send("{}\n".format(message).encode("utf-8"))
                    sleep(delay)
                client_socket.close()
            except socket.timeout:
                break
            except (KeyboardInterrupt, BrokenPipeError, ConnectionResetError):
                if client_socket:
                    client_socket.close()
                break


if __name__ == "__main__":
    main()
