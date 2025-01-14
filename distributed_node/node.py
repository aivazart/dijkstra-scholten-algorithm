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

        # Pokud nedodáno, poskládáme ID z ip:port
        self.node_id = node_id if node_id else f"{ip}:{grpc_port}"

        # Sousedé: { "node_id": (ip, port) }
        self.neighbors = {}

        # Simulace zpoždění
        self.delay = 0.0

        # Zda je uzel "killnutý" (nereaguje)
        self.killed = False

        # Kolik práce nám zbývá
        self.local_work_amount = 0

        # Dijkstra–Scholten proměnné
        self.parent_id = None
        self.child_outstanding = {}  # {child: count_of_acks}
        self.outstanding_self = 0
        self.is_initiator = False

        # Indikace, že uzel (iniciátor) již detekoval globální konec
        self.terminated = False  
        # Volitelně přidáme samostatnou proměnnou:
        self.terminated_global = False

    # -------------------------------------------------------------------------
    # Nastavení iniciátora
    # -------------------------------------------------------------------------
    def set_initiator(self):
        self.is_initiator = True
        self.outstanding_self = 1
        self.parent_id = None
        logging.debug(f"[{self.node_id}] set_initiator() => is_initiator=True, outstanding_self=1")

    # -------------------------------------------------------------------------
    # Odeslání práce dítěti => child_outstanding[child]++
    # -------------------------------------------------------------------------
    def dijkstra_scholten_on_send(self, child_id):
        old_val = self.child_outstanding.get(child_id, 0)
        self.child_outstanding[child_id] = old_val + 1
        logging.debug(
            f"[{self.node_id}] dijkstra_scholten_on_send({child_id}): {old_val} -> {old_val+1}"
        )

    # -------------------------------------------------------------------------
    # Přijetí práce => pokud nejsme iniciátor a nemáme parent, nastav parent_id
    # -------------------------------------------------------------------------
    def dijkstra_scholten_on_receive(self, sender_id):
        if self.parent_id is None and not self.is_initiator:
            self.parent_id = sender_id
            logging.debug(f"[{self.node_id}] dijkstra_scholten_on_receive(): parent_id={sender_id}")
        else:
            logging.debug(
                f"[{self.node_id}] dijkstra_scholten_on_receive(): beze změny (parent_id={self.parent_id})"
            )

    # -------------------------------------------------------------------------
    # Příjem ACK => child_outstanding[child]--
    # -------------------------------------------------------------------------
    def dijkstra_scholten_on_ack(self, child_id):
        if self.terminated_global:
            return
        if child_id in self.child_outstanding:
            old_val = self.child_outstanding[child_id]
            new_val = old_val - 1
            self.child_outstanding[child_id] = new_val
            logging.debug(f"[{self.node_id}] dijkstra_scholten_on_ack({child_id}): {old_val} -> {new_val}")
            if new_val <= 0:
                del self.child_outstanding[child_id]
        else:
            logging.debug(
                f"[{self.node_id}] dijkstra_scholten_on_ack({child_id}): nebyl v child_outstanding"
            )

        self.check_termination()

    # -------------------------------------------------------------------------
    # check_termination => pokud local_work_amount=0 a child_outstanding je prázdné,
    # akce podle role:
    #  - iniciátor => snížit outstanding_self
    #  - child => poslat ack parentovi
    # -------------------------------------------------------------------------
    def check_termination(self):
        # Pokud je node "globálně" ukončen, neděláme nic
        if self.terminated_global:
            return

        logging.debug(
            f"[{self.node_id}] check_termination(): local_work={self.local_work_amount}, "
            f"child_out={self.child_outstanding}, is_initiator={self.is_initiator}, "
            f"outstanding_self={self.outstanding_self}"
        )
        if self.local_work_amount == 0 and not self.child_outstanding:
            if self.is_initiator:
                self.outstanding_self -= 1
                logging.debug(f"[{self.node_id}] check_termination(): outstanding_self -> {self.outstanding_self}")
                if self.outstanding_self == 0:
                    logging.info(f"[{self.node_id}] Detekován GLOBÁLNÍ KONEC (DS).")
                    self.terminated = True
                    self.terminated_global = True
            else:
                self.send_ack_to_parent()

    # -------------------------------------------------------------------------
    # send_ack_to_parent
    # -------------------------------------------------------------------------
    def send_ack_to_parent(self):
        if self.parent_id is None or self.killed:
            return
        if self.parent_id not in self.neighbors:
            return

        logging.debug(f"[{self.node_id}] send_ack_to_parent() => parent={self.parent_id}")
        ip, port = self.neighbors[self.parent_id]
        try:
            with grpc.insecure_channel(f"{ip}:{port}") as channel:
                stub = ds_pb2_grpc.DSServiceStub(channel)
                time.sleep(self.delay)
                msg = ds_pb2.AckMessage(sender_id=self.node_id)
                stub.Ack(msg)
        except Exception as e:
            logging.error(f"[{self.node_id}] send_ack_to_parent() chyba: {e}")

    # -------------------------------------------------------------------------
    # send_work => DS on_send + RPC volání SendWork
    # -------------------------------------------------------------------------
    def send_work(self, child_id, amount):
        if self.killed or self.terminated_global:
            return
        if child_id not in self.neighbors:
            return

        self.dijkstra_scholten_on_send(child_id)

        ip, port = self.neighbors[child_id]
        try:
            logging.debug(f"[{self.node_id}] send_work({child_id}, {amount}) => RPC SendWork")
            with grpc.insecure_channel(f"{ip}:{port}") as channel:
                stub = ds_pb2_grpc.DSServiceStub(channel)
                time.sleep(self.delay)
                req = ds_pb2.WorkRequest(sender_id=self.node_id, work_amount=amount)
                stub.SendWork(req)
        except Exception as e:
            logging.error(f"[{self.node_id}] send_work() chyba: {e}")

    # -------------------------------------------------------------------------
    # ask_for_work_from_neighbors => dotáže se sousedů na práci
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
                    req = ds_pb2.AskForWorkRequest(sender_id=self.node_id)
                    reply = stub.AskForWork(req)
                    if reply.has_work:
                        self.local_work_amount += reply.new_work_amount
                        logging.info(f"[{self.node_id}] Dostal jsem {reply.new_work_amount} práce od {neigh_id}")
                        self.dijkstra_scholten_on_receive(neigh_id)
            except Exception as e:
                logging.error(f"[{self.node_id}] ask_for_work => Chyba: {e}")

    # -------------------------------------------------------------------------
    # main_loop => zpracování local_work_amount + delegování + ack
    # -------------------------------------------------------------------------
    def main_loop(self):
        while True:
            # Když je node killnutý, jen spíme
            if self.killed:
                time.sleep(1)
                continue

            # Pokud jsme "globálně" skončili, taky už nic neděláme
            if self.terminated_global:
                # Node přestane delegovat a zpracovávat
                time.sleep(1)
                continue

            if self.local_work_amount > 0:
                logging.info(f"[{self.node_id}] Zpracovávám práci: {self.local_work_amount} s zbývá")
                time.sleep(1)
                self.local_work_amount -= 1

                # Pokud nejsme iniciátor, ackneme za každou zpracovanou porci
                if not self.is_initiator:
                    self.send_ack_to_parent()

                # Případné delegování
                if self.local_work_amount > 2 and self.neighbors:
                    # zkusíme delegovat 1 porci
                    child_id = random.choice(list(self.neighbors.keys()))
                    self.local_work_amount -= 1
                    logging.debug(f"[{self.node_id}] deleguji 1 práci => {child_id}")
                    self.send_work(child_id, 1)

                if self.local_work_amount == 0:
                    logging.debug(f"[{self.node_id}] main_loop() => local_work=0 => ask_for_work + check_term")
                    self.ask_for_work_from_neighbors()
                    self.check_termination()
            else:
                # local_work_amount=0 => jen periodicky spíme, popř. ask_for_work
                time.sleep(1)

    # -------------------------------------------------------------------------
    # start_work => spustí výpočet (iniciátor)
    # -------------------------------------------------------------------------
    def start_work(self, amount):
        # PŘI NOVÉM VÝPOČTU VYMAŽEME DS STAV:
        self.parent_id = None
        self.child_outstanding.clear()
        self.outstanding_self = 0
        self.is_initiator = False
        self.terminated = False
        self.terminated_global = False

        # NASTAVÍME SE JAKO INICIÁTOR
        self.is_initiator = True
        self.outstanding_self = 1
        self.local_work_amount = amount

        logging.info(f"[{self.node_id}] Startuji výpočet s {amount} s práce (iniciátor)")
        logging.debug(f"[{self.node_id}] DS RESET => parent_id=None, child_outstanding={{}}, "
                    f"terminated_global=False, outstanding_self=1")

