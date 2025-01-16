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
      - work_power: time per unit of work
      - neighbors / gRPC calls
    """

    def __init__(self, ip, grpc_port, rest_port, node_id=None):
        self.ip = ip
        self.grpc_port = grpc_port
        self.rest_port = rest_port
        self.node_id = node_id if node_id else f"{ip}:{grpc_port}"

        self.neighbors = {}  # dict { node_id: (ip, port) }
        self.delay = 0.0
        self.killed = False

        # Local work
        self.local_work_amount = 0

        # Distributed System (DS) variables
        self.DefIn = 0  # Counts incoming messages needing acknowledgment
        self.DefOut = 0  # Counts outgoing messages needing acknowledgment
        self.Others = set()
        self.Parent = None
        self.Init = False

        # Work power: time per unit, set randomly at node start
        self.work_power = random.choice([1, 2, 3, 4])  # seconds per unit
        logging.info(f"[{self.node_id}] Work power set to {self.work_power} seconds per unit of work.")

    # Initialization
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

    # Join neighbor
    def join_neighbor(self, neighbor_id, ip, port):
        if neighbor_id not in self.neighbors:
            self.neighbors[neighbor_id] = (ip, port)
            logging.info(f"[{self.node_id}] Joined neighbor {neighbor_id} at {ip}:{port}")
        else:
            logging.debug(f"[{self.node_id}] Neighbor {neighbor_id} already exists.")

    # Start work => set Init=true, with local_work
    def start_work(self, amount):
        if self.Init or self.DefIn > 0 or self.DefOut > 0 or self.local_work_amount > 0:
            logging.error(f"[{self.node_id}] Cannot start new work. Current work is still in progress.")
            return
        self.init_variables()
        self.local_work_amount = amount
        self.Init = True
        logging.info(
            f"[{self.node_id}] Start work => Init=true, local_work={amount}"
        )

    # SendMessage => DefOut++ => actual gRPC call
    def send_message(self, j, work_amount):
        if j not in self.neighbors:
            logging.debug(
                f"[{self.node_id}] Neighbor {j} not found => cannot send."
            )
            return

        # DefOut++
        self.DefOut += 1
        logging.debug(f"[{self.node_id}] (MESSAGE) to {j} => DefOut={self.DefOut}")

        ip, port = self.neighbors[j]
        try:
            with grpc.insecure_channel(f"{ip}:{port}") as channel:
                stub = ds_pb2_grpc.DSServiceStub(channel)
                time.sleep(self.delay)
                req = ds_pb2.MessageRequest(
                    sender_id=self.node_id, work_amount=work_amount
                )
                stub.SendMessage(req)
            logging.debug(f"[{self.node_id}] Sent {work_amount} work to {j}")
        except Exception as e:
            logging.error(
                f"[{self.node_id}] Error sending MESSAGE to {j}: {e}"
            )
            # On failure, decrement DefOut as the message wasn't successfully sent
            self.DefOut -= 1
            logging.debug(f"[{self.node_id}] (MESSAGE) to {j} failed => DefOut={self.DefOut}")

    # Split work evenly among neighbors and self
    def split_work(self, total_work, num_partitions):
        base = total_work // num_partitions
        remainder = total_work % num_partitions
        work_distribution = [base] * num_partitions
        for i in range(remainder):
            work_distribution[i] += 1
        return work_distribution

    # SendSignal => send signals to 'Others' and to Parent, decrement DefIn
    def send_signals(self):
        # Send signals to Others
        while self.DefIn > 0 and self.Others:
            Oth = self.Others.pop()
            self.DefIn -= 1  # DefIn decremented by 1 per signal
            logging.debug(
                f"[{self.node_id}] (SIGNAL) to {Oth}, DefIn => {self.DefIn}"
            )

            if Oth in self.neighbors:
                ip, port = self.neighbors[Oth]
                try:
                    with grpc.insecure_channel(f"{ip}:{port}") as channel:
                        stub = ds_pb2_grpc.DSServiceStub(channel)
                        time.sleep(self.delay)
                        sig = ds_pb2.SignalMessage(
                            sender_id=self.node_id
                        )
                        stub.SendSignal(sig)
                    logging.debug(f"[{self.node_id}] Sent SIGNAL to {Oth}")
                except Exception as e:
                    logging.error(
                        f"[{self.node_id}] Error sending SIGNAL to {Oth}: {e}"
                    )
                    # If signal fails to send, re-add to Others and increment DefIn back
                    self.Others.add(Oth)
                    self.DefIn += 1
                    logging.debug(f"[{self.node_id}] (SIGNAL) to {Oth} failed => DefIn => {self.DefIn}")

        # Send signal to Parent if applicable
        if self.DefIn > 0 and self.Parent is not None:
            self.DefIn -= 1  # DefIn decremented by 1 per signal
            logging.debug(
                f"[{self.node_id}] (SIGNAL) to Parent={self.Parent}, DefIn => {self.DefIn}"
            )

            if self.Parent in self.neighbors:
                ip, port = self.neighbors[self.Parent]
                try:
                    with grpc.insecure_channel(f"{ip}:{port}") as channel:
                        stub = ds_pb2_grpc.DSServiceStub(channel)
                        time.sleep(self.delay)
                        sig = ds_pb2.SignalMessage(
                            sender_id=self.node_id
                        )
                        stub.SendSignal(sig)
                    logging.debug(f"[{self.node_id}] Sent SIGNAL to Parent={self.Parent}")
                except Exception as e:
                    logging.error(
                        f"[{self.node_id}] Error sending SIGNAL to Parent={self.Parent}: {e}"
                    )
                    # If signal fails to send, reassign Parent and increment DefIn back
                    self.DefIn += 1
                    logging.debug(f"[{self.node_id}] (SIGNAL) to Parent={self.Parent} failed => DefIn => {self.DefIn}")

            # If DefIn reaches 0 after sending to Parent, unset Parent
            if self.DefIn == 0:
                self.Parent = None
                logging.debug(
                    f"[{self.node_id}] => Parent set to None (DefIn=0 after signal to parent)"
                )

    # Main loop => do local work, occasionally send messages, signals
    def main_loop(self):
        while True:
            if self.killed:
                time.sleep(1)
                continue

            # If we have local work => process 1 unit
            if self.local_work_amount > 0:
                logging.info(
                    f"[{self.node_id}] Doing local work => {self.local_work_amount} left."
                )
                time.sleep(self.work_power)  # Sleep work_power seconds per unit
                self.local_work_amount -= 1

                threshold = 3  # Minimum work left to consider distributing

                # Identify delegation neighbors (children) by excluding the parent
                delegation_neighbors = [
                    n for n in self.neighbors if n != self.Parent
                ]

                # Check if delegation is possible
                if (
                    self.local_work_amount > threshold
                    and len(delegation_neighbors) > 0
                ):
                    num_partitions = len(delegation_neighbors) + 1  # Children + self
                    work_distribution = self.split_work(
                        self.local_work_amount, num_partitions
                    )
                    logging.debug(f"[{self.node_id}] Work distribution: {work_distribution}")

                    # Assign work to delegation neighbors
                    for i, neighbor_id in enumerate(delegation_neighbors):
                        work_to_send = work_distribution[i]
                        if work_to_send > 0:
                            self.send_message(neighbor_id, work_to_send)
                            # Removed duplicate logging here to prevent redundant logs

                    # Keep remaining work with self
                    work_to_keep = work_distribution[-1]
                    self.local_work_amount = work_to_keep
                    logging.debug(
                        f"[{self.node_id}] Kept {work_to_keep} work units locally."
                    )

            else:
                # local_work=0 => send signals if DefIn > 0
                self.send_signals()

                # If initiator => check for termination
                if (
                    self.Init
                    and (self.DefOut == 0)
                    and (self.DefIn == 0)
                    and (self.local_work_amount == 0)
                ):
                    logging.info(
                        f"[{self.node_id}] *** GLOBAL TERMINATION DETECTED ***"
                    )
                    self.Init = False

                time.sleep(1)
