# main.py

import logging
from flask import Flask, request, jsonify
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
    logging.info(f"[{node.node_id}] gRPC server started on port {node.grpc_port}")
    server.wait_for_termination()


def serve_rest(node):
    app = create_app(node)
    logging.info(f"[{node.node_id}] REST API started on port {node.rest_port}")
    app.run(host="0.0.0.0", port=node.rest_port, use_reloader=False)


def cli_loop(node):
    print("Enter command (help for assistance):")
    while True:
        cmd = input("> ").strip().split()
        if not cmd:
            continue

        if cmd[0] == "help":
            print("Available commands:")
            print("  neighbors             - list neighbors")
            print("  start <amount>        - start computation with the given amount of work (initiator)")
            print("  join <id> <ip> <port> - add a neighbor")
            print("  leave <id>            - remove a neighbor")
            print("  kill                  - simulate kill (node does not respond)")
            print("  revive                - revive the node")
            print("  setdelay <sec>        - set delay (seconds)")
            print("  vars                  - print DefIn, DefOut, Others, Parent, Init")
            print("  exit                  - exit CLI (node continues to run)")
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
            node.join_neighbor(n_id, ip, port)
            continue

        if cmd[0] == "leave":
            if len(cmd) < 2:
                print("Usage: leave <node_id>")
                continue
            n_id = cmd[1]
            with node.heartbeat_lock:
                if n_id in node.neighbors:
                    del node.neighbors[n_id]
                    del node.last_heartbeat[n_id]
                    logging.info(f"Manual leave: {n_id}")
                else:
                    logging.warning(f"Manual leave failed: {n_id} not found")
            continue

        if cmd[0] == "kill":
            node.killed = True
            logging.warning("Node killed (simulation).")
            continue

        if cmd[0] == "revive":
            node.killed = False
            with node.heartbeat_lock:
                current_time = time.time()
                for neighbor in node.neighbors:
                    node.last_heartbeat[neighbor] = current_time
            logging.info("Node revived.")
            continue

        if cmd[0] == "setdelay":
            if len(cmd) < 2:
                print("Usage: setdelay <seconds>")
                continue
            d = float(cmd[1])
            node.delay = d
            logging.info(f"Delay set to {d} s")
            continue

        if cmd[0] == "vars":
            print("Current variable state:")
            print(f"  DefIn  = {node.DefIn}")
            print(f"  DefOut = {node.DefOut}")
            print(f"  Others = {node.Others}")
            print(f"  Parent = {node.Parent}")
            print(f"  Init   = {node.Init}")
            continue

        if cmd[0] == "exit":
            print("Exiting CLI loop.")
            break

        print("Unknown command. Type 'help'.")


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
        print("Usage: python main.py <grpc_port> <rest_port> [<node_id>]")
        sys.exit(1)

    grpc_port = int(sys.argv[1])
    rest_port = int(sys.argv[2])
    node_id = sys.argv[3] if len(sys.argv) > 3 else None

    ip = "0.0.0.0"
    node = DistributedNode(ip, grpc_port, rest_port, node_id=node_id)

    t_grpc = threading.Thread(target=serve_grpc, args=(node,), daemon=True)
    t_grpc.start()

    t_rest = threading.Thread(target=serve_rest, args=(node,), daemon=True)
    t_rest.start()

    t_main = threading.Thread(target=node.main_loop, daemon=True)
    t_main.start()

    # Start heartbeat sender thread
    t_heartbeat_sender = threading.Thread(target=node.send_heartbeats, daemon=True)
    t_heartbeat_sender.start()

    # Start heartbeat monitor thread
    t_heartbeat_monitor = threading.Thread(target=node.heartbeat_monitor, daemon=True)
    t_heartbeat_monitor.start()

    cli_loop(node)
