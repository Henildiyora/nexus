#!/bin/bash
python -m grpc_tools.protoc \
  -I proto \
  -I $(python -c "import grpc_tools; import os; print(os.path.join(os.path.dirname(grpc_tools.__file__), '_proto'))") \
  --python_out=mcp_server \
  --grpc_python_out=mcp_server \
  proto/statestore/statestore.proto