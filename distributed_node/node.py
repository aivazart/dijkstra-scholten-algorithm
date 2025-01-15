# distributed_node/node.py

import time
import logging
import random
import grpc

import ds_pb2
import ds_pb2_grpc


class DistributedNode:
    """
    Node logic with:
      - DefIn, DefOut, Others, Parent, Init
      - local_work_amount
      - neighbors / gRPC calls
    """

    def __init__(self, ip, grpc_port, rest_port, node_id=None):
        self.ip = ip
        self.grpc_port = grpc_port
        self.rest_port = rest_port
        self.node_id = node_id if node_id else f"{ip}:{grpc_port}"

        self.neighbors = {}
        self.delay = 0.0
        self.killed = False

        # local “work”
        self.local_work_amount = 0

        # Dijkstra-like variables
        self.DefIn = 0
        self.DefOut = 0
        self.Others = set()
        self.Parent = None
        self.Init = False

    # -------------------------------------------------------------------------
    # Initialization
    # -------------------------------------------------------------------------
    def init_variables(self):
        logging.debug(
            f"[{self.node_id}] init_variables => "
            f"DefIn=0, DefOut=0, Others={{}}, Parent=None, Init=false"
        )
        self.DefIn = 0
        self.DefOut = 0
        self.Others.clear()
        self.Parent = None
        self.Init = False

    # -------------------------------------------------------------------------
    # Start work => set DefIn=1, Init=true, with local_work
    # -------------------------------------------------------------------------
    def start_work(self, amount):
        self.init_variables()
        self.local_work_amount = amount
        self.DefIn = 1
        self.Init = True
        logging.info(
            f"[{self.node_id}] Start work => DefIn=1, Init=true, local_work={amount}"
        )

    # -------------------------------------------------------------------------
    # SendMessage => if DefIn>0 => DefOut++ => actual gRPC
    # -------------------------------------------------------------------------
    def send_message(self, j, work_amount=1):
        if self.DefIn <= 0:
            logging.debug(
                f"[{self.node_id}] Can't send MESSAGE => DefIn=0 => ignoring."
            )
            return

        # DefOut++
        self.DefOut += 1
        logging.debug(f"[{self.node_id}] (MESSAGE) to {j} => DefOut={self.DefOut}")

        if j not in self.neighbors:
            logging.debug(
                f"[{self.node_id}] neighbor {j} not found => cannot send."
            )
            return

        ip, port = self.neighbors[j]
        try:
            with grpc.insecure_channel(f"{ip}:{port}") as channel:
                stub = ds_pb2_grpc.DSServiceStub(channel)
                time.sleep(self.delay)
                req = ds_pb2.MessageRequest(
                    sender_id=self.node_id, work_amount=work_amount
                )
                stub.SendMessage(req)
        except Exception as e:
            logging.error(f"[{self.node_id}] error sending MESSAGE to {j}: {e}")

    # -------------------------------------------------------------------------
    # SendSignal => if DefIn>1 => pick from Others => DefIn--
    # => receiving side => DefOut--
    # -------------------------------------------------------------------------
    def send_signal_to_others(self):
        while self.DefIn > 1 and self.Others:
            Oth = self.Others.pop()
            self.DefIn -= 1
            logging.debug(
                f"[{self.node_id}] (SIGNAL) to {Oth}, DefIn => {self.DefIn}"
            )

            if Oth in self.neighbors:
                ip, port = self.neighbors[Oth]
                try:
                    with grpc.insecure_channel(f"{ip}:{port}") as channel:
                        stub = ds_pb2_grpc.DSServiceStub(channel)
                        time.sleep(self.delay)
                        sig = ds_pb2.SignalMessage(sender_id=self.node_id)
                        stub.SendSignal(sig)
                except Exception as e:
                    logging.error(
                        f"[{self.node_id}] error sending SIGNAL to {Oth}: {e}"
                    )

    # -------------------------------------------------------------------------
    # send_signal_to_parent => if (DefIn=1 && DefOut=0 && Parent)
    # -------------------------------------------------------------------------
    def send_signal_to_parent(self):
        if (self.DefIn == 1) and (self.DefOut == 0) and (self.Parent is not None):
            self.DefIn -= 1
            logging.debug(
                f"[{self.node_id}] (SIGNAL) to Parent={self.Parent}, "
                f"DefIn => {self.DefIn}"
            )

            if self.Parent in self.neighbors:
                ip, port = self.neighbors[self.Parent]
                try:
                    with grpc.insecure_channel(f"{ip}:{port}") as channel:
                        stub = ds_pb2_grpc.DSServiceStub(channel)
                        time.sleep(self.delay)
                        sig = ds_pb2.SignalMessage(sender_id=self.node_id)
                        stub.SendSignal(sig)
                except Exception as e:
                    logging.error(
                        f"[{self.node_id}] error sending SIGNAL to "
                        f"Parent={self.Parent}: {e}"
                    )

            if self.DefIn == 0:
                self.Parent = None
                logging.debug(
                    f"[{self.node_id}] => Parent set to None "
                    f"(DefIn=0 after signal to parent)"
                )

    # -------------------------------------------------------------------------
    # main_loop => do local work, occasionally send messages, signals
    # -------------------------------------------------------------------------
    def main_loop(self):
        while True:
            if self.killed:
                time.sleep(1)
                continue

            # If we have local work => process 1 unit per second
            if self.local_work_amount > 0:
                logging.info(
                    f"[{self.node_id}] Doing local work => {self.local_work_amount} left."
                )
                time.sleep(1)
                self.local_work_amount -= 1

                # If not initiator => signal parent each portion
                if not self.Init:
                    self.send_signal_to_parent()

                # Possibly send new MESSAGES if local_work>2 and we have neighbors
                if (
                    self.local_work_amount > 2
                    and self.DefIn > 0
                    and len(self.neighbors) > 0
                ):
                    neighbor_id = random.choice(list(self.neighbors.keys()))
                    logging.debug(
                        f"[{self.node_id}] Delegating 1 work => {neighbor_id}"
                    )
                    self.send_message(neighbor_id, 1)
            else:
                # local_work=0 => systematically send signals if we still have DefIn>1
                self.send_signal_to_others()

                # then possibly signal parent
                self.send_signal_to_parent()

                # if initiator => check for termination
                if (
                    self.Init
                    and (self.DefOut == 0)
                    and (self.DefIn == 1)
                    and (self.local_work_amount == 0)
                ):
                    logging.info(
                        f"[{self.node_id}] *** GLOBAL TERMINATION DETECTED ***"
                    )
                    self.Init = False
                    self.DefIn = 0

                time.sleep(1)
