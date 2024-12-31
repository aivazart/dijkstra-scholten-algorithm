import grpc

import helloworld_pb2
import helloworld_pb2_grpc

def run():
    # Connect to the server on localhost:50051
    with grpc.insecure_channel('localhost:50051') as channel:
        stub = helloworld_pb2_grpc.GreeterStub(channel)
        
        # Create a HelloRequest message
        request = helloworld_pb2.HelloRequest(name='World')
        
        # Call the SayHello RPC method
        response = stub.SayHello(request)
        
        print(f"Received response: {response.message}")

if __name__ == '__main__':
    run()
