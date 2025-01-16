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
    """

    def __init__(self, node):
        self.node = node

    def SendMessage(self, request, context):
        """
        receiving MESSAGE from j => application request

        If node.DefIn == 0 and not node.Init => node sets Parent=j
        otherwise => add j into node.Others
        node.DefIn++
        plus local_work_amount usage
        """
        sender_id = request.sender_id
        work_amount = request.work_amount

        if self.node.killed:
            return ds_pb2.MessageReply(accepted=False, message="Node is killed")

        # optional delay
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

        self.node.DefIn += 1
        logging.debug(f"[{self.node.node_id}] => DefIn={self.node.DefIn}")

        self.node.local_work_amount += work_amount
        logging.info(
            f"[{self.node.node_id}] Current work amount={work_amount}"
        )
        return ds_pb2.MessageReply(accepted=True, message="Message accepted")

    def SendSignal(self, request, context):
        """
        receiving SIGNAL => application response
        => node.DefOut--
        => if (Init && DefOut=0 && DefIn=1 && local_work_amount=0) => termination
        """
        sender_id = request.sender_id

        if self.node.killed:
            return ds_pb2.SignalReply(success=False)

        time.sleep(self.node.delay)
        logging.info(
            f"[{self.node.node_id}] SIGNAL from {sender_id}"
        )

        # DefOut--
        if self.node.DefOut > 0:
            self.node.DefOut -= 1
            logging.debug(
                f"[{self.node.node_id}] => DefOut={self.node.DefOut} after decrement"
            )
        else:
            logging.debug(
                f"[{self.node.node_id}] SIGNAL arrived but DefOut=0? Ignoring."
            )

        # if (Init && DefOut=0 && DefIn=1 && local_work_amount=0) => global termination
        if (
            self.node.Init
            and (self.node.DefOut == 0)
            and (self.node.DefIn == 1)
            and (self.node.local_work_amount == 0)
        ):
            logging.info(f"[{self.node.node_id}] *** GLOBAL TERMINATION DETECTED ***")
            self.node.Init = False
            self.node.DefIn = 0

        return ds_pb2.SignalReply(success=True)