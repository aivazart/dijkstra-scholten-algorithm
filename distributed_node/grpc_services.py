# distributed_node/grpc_services.py

import time
import logging
import ds_pb2
import ds_pb2_grpc

class DSServiceServicer(ds_pb2_grpc.DSServiceServicer):
    def __init__(self, node):
        self.node = node

    def SendWork(self, request, context):
        # e.g. request.round_id
        sender_id = request.sender_id
        round_id = request.round_id

        # Compare round_id to our node's current_round_id
        if round_id > self.node.current_round_id:
            logging.debug(f"[{self.node.node_id}] Newer round {round_id} > {self.node.current_round_id}, resetting DS")
            self.node.reset_ds_for_new_round()
            self.node.current_round_id = round_id

        elif round_id < self.node.current_round_id:
            logging.debug(f"[{self.node.node_id}] Old round {round_id} < {self.node.current_round_id}, ignoring message.")
            return ds_pb2.WorkReply(accepted=False, message="Old round, ignoring")

        # If round_id == self.node.current_round_id, handle as normal:
        if self.node.killed:
            return ds_pb2.WorkReply(accepted=False, message="Node is killed")

        time.sleep(self.node.delay)

        work_amount = request.work_amount
        logging.info(f"[{self.node.node_id}] Přijato {work_amount} práce od {sender_id}")

        self.node.local_work_amount += work_amount
        self.node.dijkstra_scholten_on_receive(sender_id)

        return ds_pb2.WorkReply(accepted=True, message="Work accepted")


    def AskForWork(self, request, context):
        if self.node.killed:
            return ds_pb2.AskForWorkReply(has_work=False, new_work_amount=0)

        time.sleep(self.node.delay)

        sender_id = request.sender_id
        logging.info(f"[{self.node.node_id}] Dotaz na práci od {sender_id}")

        if self.node.local_work_amount > 2:
            give = self.node.local_work_amount // 2
            self.node.local_work_amount -= give
            logging.info(f"[{self.node.node_id}] Předávám {give} práce uzlu {sender_id}")
            return ds_pb2.AskForWorkReply(has_work=True, new_work_amount=give)
        else:
            return ds_pb2.AskForWorkReply(has_work=False, new_work_amount=0)

    def Ack(self, request, context):
        sender_id = request.sender_id
        round_id = request.round_id

        if round_id > self.node.current_round_id:
            logging.debug(f"[{self.node.node_id}] Ack from a *newer* round => reset DS")
            self.node.reset_ds_for_new_round()
            self.node.current_round_id = round_id

        elif round_id < self.node.current_round_id:
            logging.debug(f"[{self.node.node_id}] Ack from *older* round => ignoring.")
            return ds_pb2.AckReply(success=False)

        if self.node.killed:
            return ds_pb2.AckReply(success=False)

        time.sleep(self.node.delay)
        logging.info(f"[{self.node.node_id}] Přijat ACK od {sender_id}")

        self.node.dijkstra_scholten_on_ack(sender_id)
        return ds_pb2.AckReply(success=True)

