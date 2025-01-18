# README: Termination detection with gRPC, Python, and Dijkstra–Scholten

| | |
| ---- | ---- |
| **Autor** | Artem Aivazian |
| **Problem type** | Termination detection |
| **Algorithm** | Dijkstra-Scholten |
| **Functionality** | Distributed waiting |
| **Programming language** | Python |
| **Communication layer** | gRPC |


## 1. Prerequisites

- **Python 3** (e.g., 3.7+)
- **pip3** for installing packages
- (Optionally) **venv** for a clean virtual environment
- `grpcio`, `grpcio-tools`, `flask`, `requests`, etc. (installed from `requirements.txt`)

## 2. Installation Steps

1. **Clone or download** this repository.
2. **Install Python** (if not present).
3. **Install pip3** (if not present).

## 3. Creating and activating a Python virtual environment

```bash
# (Inside the project directory)
python3 -m venv venv
source venv/bin/activate  # On Linux/macOS
# or
venv\Scripts\activate.bat # On Windows
```
## 2. Install dependencies
```bash
pip3 install -r requirements.txt
```
## 3. Generating gRPC files
To generate gRPC service definitions:

```bash
python3 -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. ds.proto
```
This creates ds_pb2.py and ds_pb2_grpc.py in the current directory.

## 4. Running a Node
Each node is started with:

```bash
python3 main.py <grpc_port> <rest_port> [<node_id>]
```
For example, to start node1:

```bash
python3 main.py 50051 5011 "node1"
```
where
grpc_port = 50051
rest_port = 5011
node_id = "node1"

The node will launch:
- A gRPC server on port 50051
- A REST API on port 5011
- A CLI prompt in the same terminal

## 5. Creating a Ring Topology
Let’s assume three nodes:
- Node1: python3 main.py 50051 5011 "node1"
- Node2: python3 main.py 50052 5012 "node2"
- Node3: python3 main.py 50053 5013 "node3"

Connect them in a ring using CLI commands in each node’s terminal.

Example: On Node1’s CLI
```cli
> join node2 127.0.0.1 50052
> join node3 127.0.0.1 50053
> neighbors
```
(Should list node2 and node3.)


On Node2’s CLI
```bash
> join node3 127.0.0.1 50053
join node4 127.0.0.1 50054
> join node1 127.0.0.1 50051
> neighbors
On Node3’s CLI
```cli
> join node1 127.0.0.1 50051
> join node2 127.0.0.1 50052
> neighbors
```
Now all three are aware of each other, forming a ring.

## 6. REST API Usage
Each node also exposes a REST API on its <rest_port>. For instance, node1 is at http://127.0.0.1:5011/.

### 6.1 Examples of REST calls
Join (POST to /join):
```bash
curl -X POST http://127.0.0.1:5011/join \
     -H "Content-Type: application/json" \
     -d '{"node_id": "node2", "ip": "127.0.0.1", "port": "50052"}'
```

Leave (POST to /leave):
```bash
curl -X POST http://127.0.0.1:5011/leave
```

Kill node:
```bash
curl -X POST http://127.0.0.1:5011/kill
```

Revive node:
```bash
curl -X POST http://127.0.0.1:5011/revive
```

Set Delay:
```bash
curl -X POST http://127.0.0.1:5011/setDelay \
     -H "Content-Type: application/json" \
     -d '{"delay": 2.0}'
```

Start Work:
```bash
curl -X POST http://127.0.0.1:5011/startWork \
     -H "Content-Type: application/json" \
     -d '{"amount": 15}'
```

## 7. CLI Commands
Inside the node’s console prompt (the line > ), you can use:

- **help**
Prints available commands and usage.

- **neighbors**
Displays the current neighbors dictionary.

- **start <amount\>**
Initiates a new DS round with <amount\> units of local work. The node becomes the initiator.

- **join <node_id\> <ip\> <grpc_port\>**
Manually add a neighbor.

- **leave**
Correctly remove node from topology.

- **kill**
Simulate that this node is “killed” (stops reacting to requests).

- **revive**
Revive a killed node.

- **setdelay <seconds\>**
Set the network delay for sending or receiving gRPC messages.

- **exit**
Quit the CLI loop (though the node itself keeps running servers).

Example usage in Node2’s CLI
```bash
> help
> neighbors
> start 15
> join node3 127.0.0.1 50053
> leave
> kill
> revive
> setdelay 2
> exit
```
## 8. Observing Dijkstra–Scholten “DETECTED GLOBAL TERMINATION”
Initiator node logs:
```scss
[nodeX] DETECTED GLOBAL TERMINATION (DS).
```