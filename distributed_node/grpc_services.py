# distributed_node/grpc_services.py

import time
import logging
import ds_pb2
import ds_pb2_grpc

class DSServiceServicer(ds_pb2_grpc.DSServiceServicer):
    def __init__(self, node):
        self.node = node

    def SendWork(self, request, context):
        if self.node.killed:
            return ds_pb2.WorkReply(accepted=False, message="Node is killed")

        time.sleep(self.node.delay)  # simulace zpoždění

        sender_id = request.sender_id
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
        """Dítě posílá ack rodiči (this node)."""
        if self.node.killed:
            return ds_pb2.AckReply(success=False)

        time.sleep(self.node.delay)

        child_id = request.sender_id
        logging.info(f"[{self.node.node_id}] Přijat ACK od {child_id}")

        self.node.dijkstra_scholten_on_ack(child_id)

        return ds_pb2.AckReply(success=True)
