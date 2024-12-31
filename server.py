import grpc
from concurrent import futures
import time

import helloworld_pb2
import helloworld_pb2_grpc

# Implement the Greeter service
class Greeter(helloworld_pb2_grpc.GreeterServicer):
    def SayHello(self, request, context):
        print(f"Received request with name: {request.name}")
        return helloworld_pb2.HelloReply(message=f"Hello, {request.name}!")

def serve():
    # Create a gRPC server with a thread pool
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    helloworld_pb2_grpc.add_GreeterServicer_to_server(Greeter(), server)
    
    # Listen on port 50051
    server.add_insecure_port('[::]:50051')
    server.start()
    print("Server started on port 50051.")
    
    try:
        # Keep the server running
        while True:
            time.sleep(86400)  # One day in seconds
    except KeyboardInterrupt:
        server.stop(0)
        print("Server stopped.")

if __name__ == '__main__':
    serve()
