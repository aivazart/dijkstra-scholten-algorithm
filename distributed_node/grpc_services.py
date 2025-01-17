# distributed_node/grpc_services.py

import time
import logging
import ds_pb2
import ds_pb2_grpc


class DSServiceServicer(ds_pb2_grpc.DSServiceServicer):
    """
    gRPC service implementation to handle:
      - SendMessage (the "MESSAGE")
      - SendSignal (the "SIGNAL")
      - SendHeartbeat (the "HEARTBEAT")
      - SendLeave (for node departure)
    """

    def __init__(self, node):
        self.node = node

    def SendMessage(self, request, context):
        sender_id = request.sender_id
        work_amount = request.work_amount

        if self.node.killed:
            return ds_pb2.MessageReply(accepted=False, message="Node is killed")

        # Optional delay
        time.sleep(self.node.delay)
        logging.info(
            f"[{self.node.node_id}] MESSAGE from {sender_id}, amount={work_amount}"
        )

        if self.node.DefIn == 0 and not self.node.Init:
            self.node.Parent = sender_id
            logging.debug(f"[{self.node.node_id}] => Parent={sender_id}")
        else:
            self.node.Others.add(sender_id)
            logging.debug(
                f"[{self.node.node_id}] => Others += {sender_id}"
            )

        self.node.DefIn += 1  # Increment DefIn by one per message
        logging.debug(f"[{self.node.node_id}] => DefIn={self.node.DefIn}")

        # "work_amount" is added to local usage
        self.node.local_work_amount += work_amount
        logging.info(
            f"[{self.node.node_id}] Current work amount={self.node.local_work_amount}"
        )
        return ds_pb2.MessageReply(accepted=True, message="Message accepted")

    def SendSignal(self, request, context):
        sender_id = request.sender_id

        if self.node.killed:
            return ds_pb2.SignalReply(success=False)

        time.sleep(self.node.delay)
        logging.info(
            f"[{self.node.node_id}] SIGNAL from {sender_id}"
        )

        # DefOut--
        if self.node.DefOut >= 1:
            self.node.DefOut -= 1
            logging.debug(
                f"[{self.node.node_id}] => DefOut={self.node.DefOut} after decrement by 1"
            )
        else:
            logging.debug(
                f"[{self.node.node_id}] SIGNAL arrived but DefOut=0? Ignoring."
            )

        # DefIn remains unchanged here; DefIn is managed by the sender when sending signals

        # if (Init && DefOut=0 && DefIn=0 && local_work_amount=0) => termination
        if (
            self.node.Init
            and (self.node.DefOut == 0)
            and (self.node.DefIn == 0)
            and (self.node.local_work_amount == 0)
        ):
            logging.info(f"[{self.node.node_id}] *** GLOBAL TERMINATION DETECTED ***")
            self.node.Init = False

        return ds_pb2.SignalReply(success=True)

    def SendHeartbeat(self, request, context):
        sender_id = request.sender_id
        sender_ip = request.ip
        sender_port = request.port

        if self.node.killed:
            return ds_pb2.HeartbeatReply(alive=False)

        # Check if the sender is already a neighbor
        if sender_id not in self.node.neighbors:
            # Add the sender back as a neighbor
            self.node.join_neighbor(sender_id, sender_ip, sender_port)
            logging.info(f"[{self.node.node_id}] Added neighbor {sender_id} at {sender_ip}:{sender_port} upon receiving HEARTBEAT")

        # Record the heartbeat reception time
        self.node.record_heartbeat(sender_id)
        # logging.debug(f"[{self.node.node_id}] Received HEARTBEAT from {sender_id}")

        return ds_pb2.HeartbeatReply(alive=True)
  
    def SendLeave(self, request, context):
        sender_id = request.sender_id

        if self.node.killed:
            return ds_pb2.LeaveReply(success=False, message="Node is killed")

        logging.info(f"[{self.node.node_id}] Received LEAVE notification from {sender_id}")

        # Remove the leaving node from neighbors if present
        with self.node.heartbeat_lock:
            if sender_id in self.node.neighbors:
                del self.node.neighbors[sender_id]
                del self.node.last_heartbeat[sender_id]
                logging.info(f"[{self.node.node_id}] Removed neighbor {sender_id} due to leave")


        return ds_pb2.LeaveReply(success=True, message="Leave acknowledged")
