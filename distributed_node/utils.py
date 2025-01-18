# distributed_node/utils.py

import socket
import logging

def get_actual_ip():
    """
    Attempts to determine the actual IP address of the machine.
    This method connects to a dummy external address to determine the outbound IP.
    """
    try:
        # UDP socket to connect to an external server; doesn't have to be reachable
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))  # Google's DNS; address used purely for detection
        actual_ip = s.getsockname()[0]
        s.close()
        return actual_ip
    except Exception as e:
        logging.error(f"Error detecting actual IP: {e}")
        return "127.0.0.1"  # Fallback to localhost
