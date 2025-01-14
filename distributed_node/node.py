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
        self.current_round_id = 0 # track local DS round

        # Default node ID if not given
        self.node_id = node_id if node_id else f"{ip}:{grpc_port}"

        # Known neighbors
        self.neighbors = {}

        # Delay (sec) for simulated network
        self.delay = 0.0

        # Killed => no response
        self.killed = False

        # Local “work” left to do
        self.local_work_amount = 0

        # ---- Dijkstra–Scholten variables ----
        self.parent_id = None
        # child_outstanding[child_id] = how many acks we expect
        self.child_outstanding = {}
        # If I'm initiator, outstanding_self tracks how many acks I owe myself
        self.outstanding_self = 0
        self.is_initiator = False

        # “Global end” flags
        self.terminated = False
        self.terminated_global = False

    # -------------------------------------------------------------------------
    # For a brand-new DS round, if I'm initiator
    # -------------------------------------------------------------------------
    def set_initiator(self):
        self.is_initiator = True
        self.outstanding_self = 1
        self.parent_id = None
        logging.debug(f"[{self.node_id}] set_initiator => is_initiator=True, outstanding_self=1")

    # -------------------------------------------------------------------------
    # DS: on send
    # -------------------------------------------------------------------------
    def dijkstra_scholten_on_send(self, child_id):
        old_val = self.child_outstanding.get(child_id, 0)
        self.child_outstanding[child_id] = old_val + 1
        logging.debug(f"[{self.node_id}] dijkstra_scholten_on_send({child_id}): {old_val} -> {old_val+1}")

    # -------------------------------------------------------------------------
    # DS: on receive (work)
    # -------------------------------------------------------------------------
    def dijkstra_scholten_on_receive(self, sender_id):
        # If we had terminated but now see new work, treat as new DS round
        if self.terminated_global:
            self.reset_ds_for_new_round()

        if self.parent_id is None and not self.is_initiator:
            self.parent_id = sender_id
            logging.debug(f"[{self.node_id}] on_receive => parent_id={sender_id}")
        else:
            logging.debug(f"[{self.node_id}] on_receive => no change (parent_id={self.parent_id})")

    # -------------------------------------------------------------------------
    # DS: on ack
    # -------------------------------------------------------------------------
    def dijkstra_scholten_on_ack(self, child_id):
        # If we had terminated but see new ack => might be leftover from old run
        if self.terminated_global:
            logging.debug(f"[{self.node_id}] seeing ack but was in old run -> reset DS now")
            self.reset_ds_for_new_round()
            

        if child_id in self.child_outstanding:
            old_val = self.child_outstanding[child_id]
            new_val = old_val - 1
            self.child_outstanding[child_id] = new_val
            logging.debug(f"[{self.node_id}] on_ack({child_id}): {old_val} -> {new_val}")
            if new_val <= 0:
                del self.child_outstanding[child_id]
        else:
            logging.debug(f"[{self.node_id}] on_ack({child_id}): child not in child_outstanding")

        self.check_termination()

    # -------------------------------------------------------------------------
    # DS: check_termination
    # -------------------------------------------------------------------------
    def check_termination(self):
        if self.terminated_global:
            return

        logging.debug(
            f"[{self.node_id}] check_termination => local_work={self.local_work_amount}, "
            f"child_out={self.child_outstanding}, is_initiator={self.is_initiator}, "
            f"outstanding_self={self.outstanding_self}"
        )
        if self.local_work_amount == 0 and not self.child_outstanding:
            if self.is_initiator:
                self.outstanding_self -= 1
                logging.debug(f"[{self.node_id}] outstanding_self -> {self.outstanding_self}")
                if self.outstanding_self == 0:
                    logging.info(f"[{self.node_id}] Detekován GLOBÁLNÍ KONEC (DS).")
                    self.terminated = True
                    self.terminated_global = True
            else:
                self.send_ack_to_parent()

    # -------------------------------------------------------------------------
    # DS: ack to parent
    # -------------------------------------------------------------------------
    def send_ack_to_parent(self):
        if self.parent_id is None or self.killed:
            return
        if self.parent_id not in self.neighbors:
            return

        logging.debug(f"[{self.node_id}] send_ack_to_parent => {self.parent_id}")
        ip, port = self.neighbors[self.parent_id]
        try:
            with grpc.insecure_channel(f"{ip}:{port}") as channel:
                stub = ds_pb2_grpc.DSServiceStub(channel)
                time.sleep(self.delay)
                ack_msg = ds_pb2.AckMessage(
                    sender_id=self.node_id,
                    round_id=self.current_round_id  # <--- important
                )
                stub.Ack(ack_msg)
        except Exception as e:
            logging.error(f"[{self.node_id}] send_ack_to_parent error: {e}")


    # -------------------------------------------------------------------------
    # Send work => DS on_send + gRPC
    # -------------------------------------------------------------------------
    def send_work(self, child_id, amount):
        if self.killed or self.terminated_global:
            return

        if child_id not in self.neighbors:
            return

        self.dijkstra_scholten_on_send(child_id)
        ip, port = self.neighbors[child_id]
        try:
            logging.debug(f"[{self.node_id}] send_work => {child_id}, amount={amount}")
            with grpc.insecure_channel(f"{ip}:{port}") as channel:
                stub = ds_pb2_grpc.DSServiceStub(channel)
                time.sleep(self.delay)
                req = ds_pb2.WorkRequest(
                    sender_id=self.node_id,
                    work_amount=amount,
                    round_id=self.current_round_id  # <--- important
                )
                stub.SendWork(req)
        except Exception as e:
            logging.error(f"[{self.node_id}] send_work error: {e}")


    # -------------------------------------------------------------------------
    # ask_for_work => from neighbors
    # -------------------------------------------------------------------------
    def ask_for_work_from_neighbors(self):
        if self.killed or self.terminated_global:
            return

        for neigh_id, (ip, port) in self.neighbors.items():
            if self.killed or self.terminated_global:
                return
            try:
                logging.debug(f"[{self.node_id}] ask_for_work => {neigh_id}")
                with grpc.insecure_channel(f"{ip}:{port}") as channel:
                    stub = ds_pb2_grpc.DSServiceStub(channel)
                    time.sleep(self.delay)
                    req = ds_pb2.AskForWorkRequest(
                        sender_id=self.node_id,
                        round_id=self.current_round_id  # <--- important
                    )
                    reply = stub.AskForWork(req)
                    if reply.has_work:
                        self.local_work_amount += reply.new_work_amount
                        logging.info(f"[{self.node_id}] Dostal jsem {reply.new_work_amount} práce od {neigh_id}")
                        self.dijkstra_scholten_on_receive(neigh_id)
            except Exception as e:
                logging.error(f"[{self.node_id}] ask_for_work => error: {e}")


    # -------------------------------------------------------------------------
    # main_loop
    # -------------------------------------------------------------------------
    def main_loop(self):
        while True:
            if self.killed:
                time.sleep(1)
                continue

            if self.terminated_global:
                # In simplest approach, do nothing more
                time.sleep(1)
                continue

            if self.local_work_amount > 0:
                logging.info(f"[{self.node_id}] Zpracovávám práci: {self.local_work_amount} s zbývá")
                time.sleep(1)
                self.local_work_amount -= 1

                # If child => ack parent each “porce”
                if not self.is_initiator:
                    self.send_ack_to_parent()

                # Possibly delegate
                if self.local_work_amount > 2 and self.neighbors:
                    child_id = random.choice(list(self.neighbors.keys()))
                    self.local_work_amount -= 1
                    logging.debug(f"[{self.node_id}] deleguji 1 práci => {child_id}")
                    self.send_work(child_id, 1)

                if self.local_work_amount == 0:
                    logging.debug(f"[{self.node_id}] main_loop => local_work=0 => ask_for_work + check_term")
                    self.ask_for_work_from_neighbors()
                    self.check_termination()
            else:
                # local_work_amount=0 => just periodically check or ask
                time.sleep(1)

    # -------------------------------------------------------------------------
    # start_work => new DS round if I'm initiator
    # -------------------------------------------------------------------------
    def start_work(self, amount):
        self.reset_ds_for_new_round()

        # Bump the round ID for each new DS round
        self.current_round_id += 1
        self.is_initiator = True
        self.outstanding_self = 1
        self.local_work_amount = amount

        logging.info(f"[{self.node_id}] Startuji výpočet (round={self.current_round_id}) "
                    f"s {amount} s práce (iniciátor)")

    # -------------------------------------------------------------------------
    # Helper: reset DS for brand-new round (this method can also be called
    # if we detect new work after we've previously ended)
    # -------------------------------------------------------------------------
    def reset_ds_for_new_round(self):
        logging.debug(f"[{self.node_id}] Reset DS for new round")
        self.parent_id = None
        self.child_outstanding.clear()
        self.outstanding_self = 0
        self.is_initiator = False
        self.terminated = False
        self.terminated_global = False

