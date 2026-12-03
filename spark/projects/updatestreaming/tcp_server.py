# -*- coding: utf-8 -*-

import socket
from time import sleep
import click


SERVER_HOST = "localhost"
SERVER_PORT = 9999
SERVER_WAIT_FOR_CONNECTION = 10
MESSAGE_DELAY = 4


@click.command()
@click.option("-h", "--host", default=SERVER_HOST, help="Server host.")
@click.option("-p", "--port", default=SERVER_PORT, help="Server port.")
@click.option("-d", "--delay", default=MESSAGE_DELAY, help="Delay between messages.")
def main(host, port, delay):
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
                while True:
                    # every `delay` seconds send numbers 0..19
                    for i in range(20):
                        client_socket.send("{}\n".format(i).encode("utf-8"))
                    sleep(delay)
            except socket.timeout:
                break
            except (KeyboardInterrupt, BrokenPipeError, ConnectionResetError):
                if client_socket:
                    client_socket.close()
                break


if __name__ == "__main__":
    main()
