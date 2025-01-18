
import time
import logging
import random
import grpc
import threading

import ds_pb2
import ds_pb2_grpc
from distributed_node.utils import get_actual_ip

class DistributedNode:
    """
    Node logic with:
      - DefIn, DefOut, Others, Parent, Init
      - local_work_amount
      - work_power: time per unit of work
      - neighbors / gRPC calls
      - Heartbeat mechanism
    """

    def __init__(self, ip, grpc_port, rest_port, node_id=None):
        if ip == "0.0.0.0" or ip is None:
            ip = get_actual_ip()
        self.ip = ip
        self.grpc_port = grpc_port
        self.rest_port = rest_port
        self.node_id = node_id if node_id else f"{ip}:{grpc_port}"
        logging.debug(
            f"[{self.node_id}] CURRENT IP ={self.ip}"
        )

        self.neighbors = {}  # dict { node_id: (ip, port) }
        self.delay = 0.0
        self.killed = False
        self.leaving = False 

        # Local work
        self.local_work_amount = 0

        # DS variables
        self.DefIn = 0
        self.DefOut = 0 
        self.Others = set()
        self.Parent = None
        self.Init = False

        # Heartbeat variables
        self.heartbeat_interval = 5  # seconds
        self.heartbeat_timeout = 15  # seconds
        self.last_heartbeat = {}  # dict { node_id: last_heartbeat_timestamp }
        self.heartbeat_lock = threading.Lock()

        # Work power: time per unit, set randomly at node start PRODUCTION
        # self.work_power = random.choice([1, 2, 3, 4])  # seconds per unit
        self.work_power = 1  # seconds per unit DEBUG
        logging.info(f"[{self.node_id}] Work power set to {self.work_power} seconds per unit of work.")

        # Flag to prevent multiple work distributions
        self.has_distributed_work = False

        # Initialize heartbeat monitoring thread
        self.monitor_thread = threading.Thread(target=self.heartbeat_monitor, daemon=True)
        self.monitor_thread.start()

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
        self.has_distributed_work = False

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

    # SendSignal
    def send_signals(self):
        # Conditions to send signal to Parent
        if (len(self.Others) == 0 and self.DefIn == 1 and self.DefOut == 0 and 
            self.Parent is not None and self.local_work_amount == 0):
            try:
                if self.Parent in self.neighbors:
                    ip, port = self.neighbors[self.Parent]
                    with grpc.insecure_channel(f"{ip}:{port}") as channel:
                        stub = ds_pb2_grpc.DSServiceStub(channel)
                        sig = ds_pb2.SignalMessage(
                            sender_id=self.node_id
                        )
                        stub.SendSignal(sig)
                    logging.debug(f"[{self.node_id}] Sent SIGNAL to Parent={self.Parent}")
                    # After sending the signal, unset the parent and mark signal as sent
                    self.Parent = None
                    self.DefIn -= 1
                    logging.debug(
                        f"[{self.node_id}] => Parent set to None (DefOut=0, DefIn=0, Others empty after signal to parent)"
                    )
            except Exception as e:
                logging.error(
                    f"[{self.node_id}] Error sending SIGNAL to Parent={self.Parent}: {e}"
                )
                # If signal fails to send, consider retrying or handling accordingly

        # Conditions to send signals to nodes in Others
        elif (len(self.Others) > 0 and self.local_work_amount == 0):
            for node in list(self.Others):
                try:
                    if node in self.neighbors:
                        ip, port = self.neighbors[node]
                        with grpc.insecure_channel(f"{ip}:{port}") as channel:
                            stub = ds_pb2_grpc.DSServiceStub(channel)
                            sig = ds_pb2.SignalMessage(
                                sender_id=self.node_id
                            )
                            stub.SendSignal(sig)
                        logging.debug(f"[{self.node_id}] Sent SIGNAL to Others={node}")
                        # After sending the signal, remove the node from Others
                        self.Others.remove(node)
                        self.DefIn -= 1
                        logging.debug(
                            f"[{self.node_id}] => Removed node from Others Others={node} and DefIn decremented to={self.DefIn}"
                        )
                except Exception as e:
                    logging.error(
                        f"[{self.node_id}] Error sending SIGNAL to Others={node}: {e}"
                    )
                    # Optionally, implement retry logic or mark the node as failed

    # SendHeartbeat to all neighbors
    def send_heartbeats(self):
        while True:
            if not self.killed and not self.leaving:
                for neighbor_id in list(self.neighbors.keys()):
                    try:
                        ip, port = self.neighbors[neighbor_id]
                        with grpc.insecure_channel(f"{ip}:{port}") as channel:
                            stub = ds_pb2_grpc.DSServiceStub(channel)
                            req = ds_pb2.HeartbeatRequest(
                                sender_id=self.node_id,
                                ip=self.ip,
                                port=self.grpc_port
                            )
                            stub.SendHeartbeat(req)
                        # Optionally log successful heartbeats
                        # logging.debug(f"[{self.node_id}] Sent HEARTBEAT to {neighbor_id}")
                    except Exception as e:
                        logging.error(
                            f"[{self.node_id}] Error sending HEARTBEAT to {neighbor_id}: {e}"
                        )
                time.sleep(self.heartbeat_interval)
            else:
                # If the node is killed or leaving, wait before checking again
                time.sleep(1)

    #------------------------------------------------
    # MAIN LOOP
    #------------------------------------------------
    def main_loop(self):
        # Start heartbeat sender thread
        heartbeat_sender_thread = threading.Thread(target=self.send_heartbeats, daemon=True)
        heartbeat_sender_thread.start()

        while True:
            if self.killed or self.leaving:
                time.sleep(1)
                continue

            # If we have local work => process 1 unit
            if self.local_work_amount > 0:
                logging.info(
                    f"[{self.node_id}] Doing local work => {self.local_work_amount} left."
                )
                time.sleep(self.work_power)  # Sleep work_power seconds per unit
                self.local_work_amount -= 1

                # Check if work has already been distributed
                if not self.has_distributed_work:
                    # Identify delegation neighbors (children) by excluding the parent
                    delegation_neighbors = [
                        n for n in self.neighbors if n != self.Parent
                    ]

                    # Check if there are delegation neighbors to distribute work
                    if len(delegation_neighbors) > 0:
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

                        # Keep remaining work with self
                        work_to_keep = work_distribution[-1]
                        self.local_work_amount = work_to_keep
                        logging.debug(
                            f"[{self.node_id}] Kept {work_to_keep} work units locally."
                        )

                        # Mark that work has been distributed to prevent further distributions
                        self.has_distributed_work = True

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

    #------------------------------------------------
    # HEARTBEAT PART
    #------------------------------------------------

    # Join neighbor
    def join_neighbor(self, neighbor_id, ip, port):
        if neighbor_id not in self.neighbors:
            self.neighbors[neighbor_id] = (ip, port)
            logging.info(f"[{self.node_id}] Joined neighbor {neighbor_id} at {ip}:{port}")
            with self.heartbeat_lock:
                self.last_heartbeat[neighbor_id] = time.time()
        else:
            logging.debug(f"[{self.node_id}] Neighbor {neighbor_id} already exists.")

    # Record heartbeat reception
    def record_heartbeat(self, neighbor_id):
        with self.heartbeat_lock:
            if neighbor_id in self.neighbors:
                self.last_heartbeat[neighbor_id] = time.time()


    # Heartbeat monitor to detect failed nodes
    def heartbeat_monitor(self):
        while True:
            time.sleep(self.heartbeat_interval)
            current_time = time.time()
            failed_nodes = []
            with self.heartbeat_lock:
                for neighbor_id, last_time in list(self.last_heartbeat.items()):
                    if current_time - last_time > self.heartbeat_timeout:
                        failed_nodes.append(neighbor_id)

            for node_id in failed_nodes:
                logging.warning(f"[{self.node_id}] Detected failed neighbor {node_id}")
                with self.heartbeat_lock:
                    if node_id in self.neighbors:
                        del self.neighbors[node_id]
                    if node_id in self.last_heartbeat:
                        del self.last_heartbeat[node_id]
                
                # If the failed node was the parent, handle accordingly without reconnection
                if node_id == self.Parent:
                    logging.info(f"[{self.node_id}] Parent {node_id} failed. No automated reconnection.")
                    self.Parent = None
                
                # If the failed node was a child, remove it from Others
                if node_id in self.Others:
                    self.Others.remove(node_id)
                    # Optionally, notify the child to find a new parent if needed
                    # Since automated reconnection is removed, this step can be omitted

                # Log the event
                logging.info(f"[{self.node_id}] Removed {node_id} from neighbors due to failure")

    # Method to Handle Leaving the Network
    def leave(self):
        """
        Gracefully leave the network by notifying all neighbors.
        """
        if self.leaving:
            logging.warning(f"[{self.node_id}] Already in the process of leaving.")
            return

        self.leaving = True
        logging.info(f"[{self.node_id}] Initiating graceful leave from the network.")

        # Notify all neighbors about leaving
        for neighbor_id in list(self.neighbors.keys()):
            ip, port = self.neighbors[neighbor_id]
            try:
                with grpc.insecure_channel(f"{ip}:{port}") as channel:
                    stub = ds_pb2_grpc.DSServiceStub(channel)
                    req = ds_pb2.LeaveRequest(sender_id=self.node_id)
                    stub.SendLeave(req)
                logging.debug(f"[{self.node_id}] Sent LEAVE to {neighbor_id}")
            except Exception as e:
                logging.error(f"[{self.node_id}] Error sending LEAVE to {neighbor_id}: {e}")

        # Clear neighbors
        with self.heartbeat_lock:
            self.neighbors.clear()
            self.last_heartbeat.clear()

        # Optionally, stop other threads or perform cleanup
        # For example, you might want to stop the main loop
        # Here, we'll just set leaving=True and let threads exit gracefully

        logging.info(f"[{self.node_id}] Successfully left the network.")
