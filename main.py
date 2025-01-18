# main.py

import logging
from flask import Flask, request, jsonify
import sys
import time
import threading
from concurrent import futures
import argparse
import grpc

from distributed_node.node import DistributedNode
from distributed_node.grpc_services import DSServiceServicer
from distributed_node.rest_api import create_app
from distributed_node.utils import get_actual_ip

import ds_pb2_grpc

def parse_arguments():
    parser = argparse.ArgumentParser(description="Distributed Node for Dijkstra-Scholten Algorithm")
    parser.add_argument("grpc_port", type=int, help="gRPC port to listen on")
    parser.add_argument("rest_port", type=int, help="REST API port to listen on")
    parser.add_argument("--ip", type=str, default=None, help="Actual IP address of the node")
    parser.add_argument("--node_id", type=str, default=None, help="Unique identifier for the node")
    return parser.parse_args()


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
        try:
            cmd = input("> ").strip().split()
        except EOFError:
            # Handle Ctrl+D gracefully
            print("\nExiting CLI loop.")
            break
        if not cmd:
            continue

        if cmd[0] == "help":
            print("Available commands:")
            print("  neighbors             - list neighbors")
            print("  start <amount>        - start computation with the given amount of work (initiator)")
            print("  join <id> <ip> <port> - add a neighbor")
            print("  leave                 - gracefully leave the network")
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
            try:
                amount = int(cmd[1])
                node.start_work(amount)
            except ValueError:
                print("Error: <amount> must be an integer.")
            continue

        if cmd[0] == "join":
            if len(cmd) < 4:
                print("Usage: join <node_id> <ip> <port>")
                continue
            n_id, ip, port = cmd[1], cmd[2], cmd[3]
            try:
                node.join_neighbor(n_id, ip, int(port))
            except ValueError:
                print("Error: <port> must be an integer.")
            continue

        if cmd[0] == "leave":
            # Execute leave locally
            node.leave()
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
            try:
                d = float(cmd[1])
                node.delay = d
                logging.info(f"Delay set to {d} s")
            except ValueError:
                print("Error: <seconds> must be a number.")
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

    args = parse_arguments()

    # Use the provided IP or detect it automatically
    ip = args.ip if args.ip else get_actual_ip()
    node_id = args.node_id

    node = DistributedNode(ip, args.grpc_port, args.rest_port, node_id=node_id)

    # Log the initialized IP and Node ID for verification
    logging.info(f"[{node.node_id}] Initialized with IP: {node.ip}")

    t_grpc = threading.Thread(target=serve_grpc, args=(node,), daemon=True)
    t_grpc.start()

    t_rest = threading.Thread(target=serve_rest, args=(node,), daemon=True)
    t_rest.start()

    t_main = threading.Thread(target=node.main_loop, daemon=True)
    t_main.start()

    cli_loop(node)
