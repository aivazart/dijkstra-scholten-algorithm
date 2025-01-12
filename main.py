# main.py

import sys
import time
import logging
import threading
from concurrent import futures

import grpc

from distributed_node.node import DistributedNode
from distributed_node.grpc_services import DSServiceServicer
from distributed_node.rest_api import create_app

import ds_pb2_grpc


def serve_grpc(node):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    ds_pb2_grpc.add_DSServiceServicer_to_server(DSServiceServicer(node), server)
    server.add_insecure_port(f"[::]:{node.grpc_port}")
    server.start()
    logging.info(f"[{node.node_id}] gRPC server spuštěn na portu {node.grpc_port}")
    server.wait_for_termination()


def serve_rest(node):
    app = create_app(node)
    logging.info(f"[{node.node_id}] REST API spuštěno na portu {node.rest_port}")
    app.run(host="0.0.0.0", port=node.rest_port, use_reloader=False)


def cli_loop(node):
    print("Zadej příkaz (help pro nápovědu):")
    while True:
        cmd = input("> ").strip().split()
        if not cmd:
            continue

        if cmd[0] == "help":
            print("Dostupné příkazy:")
            print("  neighbors             - vypíše sousedy")
            print("  start <amount>        - spustí výpočet s daným množstvím práce (iniciátor)")
            print("  join <id> <ip> <port> - přidá souseda")
            print("  leave <id>            - odebere souseda")
            print("  kill                  - simuluje kill (uzel nereaguje)")
            print("  revive                - uzel znovu oživí")
            print("  setdelay <sec>        - nastaví zpoždění (s)")
            print("  exit                  - ukončí CLI (uzel ale běží dál)")
            continue

        if cmd[0] == "neighbors":
            print(node.neighbors)
            continue

        if cmd[0] == "start":
            if len(cmd) < 2:
                print("Usage: start <amount>")
                continue
            amount = int(cmd[1])
            node.start_work(amount)
            continue

        if cmd[0] == "join":
            if len(cmd) < 4:
                print("Usage: join <node_id> <ip> <grpc_port>")
                continue
            n_id, ip, port = cmd[1], cmd[2], cmd[3]
            node.neighbors[n_id] = (ip, port)
            logging.info(f"Manuální join: {n_id} -> {ip}:{port}")
            continue

        if cmd[0] == "leave":
            if len(cmd) < 2:
                print("Usage: leave <node_id>")
                continue
            n_id = cmd[1]
            if n_id in node.neighbors:
                del node.neighbors[n_id]
                logging.info(f"Manuální leave: {n_id}")
            continue

        if cmd[0] == "kill":
            node.killed = True
            logging.warning("Node killed (simulace).")
            continue

        if cmd[0] == "revive":
            node.killed = False
            logging.info("Node revived.")
            continue

        if cmd[0] == "setdelay":
            if len(cmd) < 2:
                print("Usage: setdelay <seconds>")
                continue
            d = float(cmd[1])
            node.delay = d
            logging.info(f"Delay nastaven na {d} s")
            continue

        if cmd[0] == "exit":
            print("Ukončuji CLI smyčku.")
            break

        print("Neznámý příkaz. Napiš 'help'.")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.DEBUG,
        format='%(asctime)s [%(levelname)s] %(message)s',
        handlers=[
            logging.StreamHandler(sys.stdout),
            logging.FileHandler("distributed_node.log", mode='a', encoding='utf-8')
        ]
    )

    if len(sys.argv) < 3:
        print("Použití: python main.py <grpc_port> <rest_port> [<node_id>]")
        sys.exit(1)

    grpc_port = int(sys.argv[1])
    rest_port = int(sys.argv[2])
    node_id = sys.argv[3] if len(sys.argv) > 3 else None

    ip = "0.0.0.0"
    node = DistributedNode(ip, grpc_port, rest_port, node_id=node_id)

    # Spuštění gRPC serveru
    t_grpc = threading.Thread(target=serve_grpc, args=(node,), daemon=True)
    t_grpc.start()

    # Spuštění REST serveru
    t_rest = threading.Thread(target=serve_rest, args=(node,), daemon=True)
    t_rest.start()

    # Spuštění hlavní smyčky uzlu
    t_main = threading.Thread(target=node.main_loop, daemon=True)
    t_main.start()

    # CLI (v main threadu)
    cli_loop(node)
