# distributed_node/node.py

import time
import logging
import random
import grpc

import ds_pb2
import ds_pb2_grpc


class DistributedNode:
    def __init__(self, ip, grpc_port, rest_port, node_id=None):
        self.ip = ip
        self.grpc_port = grpc_port
        self.rest_port = rest_port

        self.node_id = node_id if node_id else f"{ip}:{grpc_port}"

        self.neighbors = {}

        self.delay = 0.0

        self.killed = False

        self.local_work_amount = 0

        self.parent_id = None
        self.child_outstanding = {}
        self.outstanding_self = 0
        self.is_initiator = False
        self.terminated = False

    def set_initiator(self):
        self.is_initiator = True
        self.outstanding_self = 1 
        self.parent_id = None
        logging.debug(
            f"[{self.node_id}] set_initiator(): is_initiator={self.is_initiator}, "
            f"outstanding_self={self.outstanding_self}, parent_id={self.parent_id}"
        )

    def dijkstra_scholten_on_send(self, child_id):
        old_value = self.child_outstanding.get(child_id, 0)
        new_value = old_value + 1
        self.child_outstanding[child_id] = new_value
        logging.debug(
            f"[{self.node_id}] dijkstra_scholten_on_send({child_id}): "
            f"child_outstanding[{child_id}] z {old_value} na {new_value}"
        )


    def dijkstra_scholten_on_receive(self, sender_id):
        if self.parent_id is None and not self.is_initiator:
            self.parent_id = sender_id
            logging.debug(
                f"[{self.node_id}] dijkstra_scholten_on_receive(): "
                f"nastavuji parent_id={sender_id}"
            )
        else:
            logging.debug(
                f"[{self.node_id}] dijkstra_scholten_on_receive(): "
                f"parent_id neměním (již mám {self.parent_id}, is_initiator={self.is_initiator})"
            )

    def dijkstra_scholten_on_ack(self, child_id):
        if child_id in self.child_outstanding:
            old_value = self.child_outstanding[child_id]
            new_value = old_value - 1
            self.child_outstanding[child_id] = new_value
            logging.debug(
                f"[{self.node_id}] dijkstra_scholten_on_ack({child_id}): "
                f"child_outstanding[{child_id}] z {old_value} na {new_value}"
            )
            if self.child_outstanding[child_id] <= 0:
                del self.child_outstanding[child_id]
                logging.debug(
                    f"[{self.node_id}] dijkstra_scholten_on_ack({child_id}): "
                    f"child_outstanding[{child_id}] odstraněn (== 0)"
                )
        else:
            logging.debug(
                f"[{self.node_id}] dijkstra_scholten_on_ack({child_id}): "
                f"child {child_id} nebyl ve child_outstanding (???)"
            )
        self.check_termination()


    def check_termination(self):
        logging.debug(
            f"[{self.node_id}] check_termination(): "
            f"local_work_amount={self.local_work_amount}, "
            f"child_outstanding={self.child_outstanding}, "
            f"is_initiator={self.is_initiator}, "
            f"outstanding_self={self.outstanding_self}"
        )
        if self.local_work_amount == 0 and not self.child_outstanding:
            # Jsme v klidu
            if self.is_initiator:
                self.outstanding_self -= 1
                logging.debug(
                    f"[{self.node_id}] check_termination(): snižuji outstanding_self -> {self.outstanding_self}"
                )
                if self.outstanding_self == 0:
                    logging.info(f"[{self.node_id}] Detekován GLOBÁLNÍ KONEC (DS).")
                    self.terminated = True
            else:
                self.send_ack_to_parent()


    def send_ack_to_parent(self):
        if self.parent_id is None:
            logging.debug(
                f"[{self.node_id}] send_ack_to_parent(): nemám parent_id, nic neposílám."
            )
            return
        if self.killed:
            logging.debug(
                f"[{self.node_id}] send_ack_to_parent(): node je killnutý, nekonám."
            )
            return
        if self.parent_id not in self.neighbors:
            logging.debug(
                f"[{self.node_id}] send_ack_to_parent(): parent_id={self.parent_id} není v neighbors."
            )
            return

        logging.debug(
            f"[{self.node_id}] send_ack_to_parent(): posílám ack parentovi={self.parent_id}"
        )
        ip, port = self.neighbors[self.parent_id]
        try:
            with grpc.insecure_channel(f"{ip}:{port}") as channel:
                stub = ds_pb2_grpc.DSServiceStub(channel)
                time.sleep(self.delay)  # simulace zpoždění
                ack_msg = ds_pb2.AckMessage(sender_id=self.node_id)
                stub.Ack(ack_msg)
        except Exception as e:
            logging.error(f"[{self.node_id}] Chyba při send_ack_to_parent: {e}")


    def send_work(self, child_id, work_amount):
        if self.killed:
            logging.debug(f"[{self.node_id}] send_work({child_id}, {work_amount}): node je killnutý, nekonám.")
            return
        if child_id not in self.neighbors:
            logging.debug(f"[{self.node_id}] send_work({child_id}, {work_amount}): child není v neighbors.")
            return

        self.dijkstra_scholten_on_send(child_id)

        (ip, port) = self.neighbors[child_id]
        try:
            logging.debug(f"[{self.node_id}] send_work(): odesílám {work_amount} práce -> {child_id}")
            with grpc.insecure_channel(f"{ip}:{port}") as channel:
                stub = ds_pb2_grpc.DSServiceStub(channel)
                time.sleep(self.delay)  # simulace zpoždění
                req = ds_pb2.WorkRequest(
                    sender_id=self.node_id,
                    work_amount=work_amount
                )
                stub.SendWork(req)
        except Exception as e:
            logging.error(f"[{self.node_id}] Chyba při send_work: {e}")


    def ask_for_work_from_neighbors(self):
        if self.killed:
            logging.debug(f"[{self.node_id}] ask_for_work_from_neighbors(): node je killnutý, nekonám.")
            return

        for neigh_id, (ip, port) in self.neighbors.items():
            if self.killed:
                return
            try:
                logging.debug(f"[{self.node_id}] ask_for_work_from_neighbors(): ptám se {neigh_id}")
                with grpc.insecure_channel(f"{ip}:{port}") as channel:
                    stub = ds_pb2_grpc.DSServiceStub(channel)
                    time.sleep(self.delay)
                    req = ds_pb2.AskForWorkRequest(sender_id=self.node_id)
                    reply = stub.AskForWork(req)
                    if reply.has_work:
                        self.local_work_amount += reply.new_work_amount
                        logging.info(f"[{self.node_id}] Dostal jsem {reply.new_work_amount} práce od {neigh_id}")
                        self.dijkstra_scholten_on_receive(neigh_id)
            except Exception as e:
                logging.error(f"[{self.node_id}] Chyba při ask_for_work: {e}")


    def main_loop(self):
        while True:
            if self.killed:
                time.sleep(1)
                continue

            if self.local_work_amount > 0:
                logging.info(f"[{self.node_id}] Zpracovávám práci: {self.local_work_amount} s zbývá")
                time.sleep(1)
                self.local_work_amount -= 1

                if not self.is_initiator:
                    self.send_ack_to_parent()

                if self.local_work_amount > 2 and self.neighbors:
                    child_id = random.choice(list(self.neighbors.keys()))
                    logging.debug(
                        f"[{self.node_id}] main_loop(): deleguji 1 práci do {child_id}, "
                        f"zbývalo={self.local_work_amount + 1}"
                    )
                    self.local_work_amount -= 1
                    self.send_work(child_id, 1)

                if self.local_work_amount == 0:
                    logging.debug(f"[{self.node_id}] main_loop(): local_work_amount=0 -> ask_for_work + check_termination")
                    self.ask_for_work_from_neighbors()
                    self.check_termination()

            else:
                time.sleep(1)

    def start_work(self, amount):
        self.local_work_amount = amount
        self.set_initiator()
        logging.info(f"[{self.node_id}] Startuji výpočet s {amount} s práce (iniciátor)")
