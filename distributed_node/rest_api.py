# distributed_node/rest_api.py

import logging
from flask import Flask, request, jsonify

app = Flask(__name__)
global_node = None


@app.route("/join", methods=["POST"])
def join_node():
    if global_node.killed:
        return jsonify({"status": "fail", "message": "Node is killed"}), 400

    data = request.json
    new_node_id = data["node_id"]
    ip = data["ip"]
    port = data["port"]

    global_node.neighbors[new_node_id] = (ip, port)
    logging.info(f"[{global_node.node_id}] Přidávám souseda: {new_node_id} -> {ip}:{port}")
    return jsonify({"status": "ok"}), 200


@app.route("/leave", methods=["POST"])
def leave_node():
    data = request.json
    leaving_node_id = data["node_id"]
    if leaving_node_id in global_node.neighbors:
        del global_node.neighbors[leaving_node_id]
        logging.info(f"[{global_node.node_id}] Odebírám souseda: {leaving_node_id}")
        return jsonify({"status": "ok"}), 200
    else:
        return jsonify({"status": "fail", "message": "not found"}), 404


@app.route("/kill", methods=["POST"])
def kill_node():
    global_node.killed = True
    logging.warning(f"[{global_node.node_id}] Node byl KILLED.")
    return jsonify({"status": "ok"}), 200


@app.route("/revive", methods=["POST"])
def revive_node():
    global_node.killed = False
    logging.info(f"[{global_node.node_id}] Node byl REVIVED.")
    return jsonify({"status": "ok"}), 200


@app.route("/setDelay", methods=["POST"])
def set_delay():
    data = request.json
    delay = float(data["delay"])
    global_node.delay = delay
    logging.info(f"[{global_node.node_id}] Nastavuji delay = {delay} s")
    return jsonify({"status": "ok"}), 200


@app.route("/startWork", methods=["POST"])
def start_work():
    data = request.json
    amount = int(data["amount"])
    global_node.start_work(amount)
    return jsonify({"status": "ok"}), 200


def create_app(node):
    global global_node
    global_node = node
    return app
