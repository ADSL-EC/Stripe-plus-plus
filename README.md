# README

## Overview

Stripe-plus-plus is a distributed storage prototype based on erasure coding.  
The system consists of four process types:

- **Coordinator** – manages metadata, coding parameters, and stripe layout.
- **Proxy** – one per cluster; fronts each cluster, receives data from clients and forwards it to DataNodes.
- **DataNode** – stores data and parity blocks and updates them on writes.
- **Client** – provides APIs for object upload, read, and recovery; `project/run_cpp/main_client.cpp` is a test/benchmark entry.

Components communicate via **gRPC** and **TCP (ASIO)**. Low-level coding is implemented using **ISA-L (Intel Storage Acceleration Library)**.

---

## Code Layout

- **`project/`**  
  - `CMakeLists.txt`: build configuration that produces executables like `run_coordinator`, `run_proxy`, `run_datanode`, `main_client`, `main_test`.  
  - `src/`: implementations of client, coordinator, proxy, datanode, configuration, erasure coding, and the proto definitions / generated code.  
  - `run_cpp/`: entry points for each component (`run_coordinator.cpp`, `run_proxy.cpp`, `run_datanode.cpp`, `main_client.cpp`).  
  - `config/`: system-wide and cluster topology configuration.

---

## Build Instructions

Prerequisites (directly on the machine or via `third_party`):

- CMake ≥ 3.22  
- C++17 compiler (GCC / Clang)  
- gRPC + Protobuf (C++)  
- ISA-L  
- ASIO headers  
- Jerasure / gf-complete (if still linked)

From the repository root:

```bash
cd project
mkdir -p cmake/build
cd cmake/build
cmake ../..
make -j
```

Executables will be generated under `project/cmake/build/`.

---

## Configuration Files

### 1. `project/config/parameterConfiguration.xml`

Loaded by `ECProject::Config`. Typical fields:

- **`BlockSize`** – block size in bytes.  
- **`DatanodeNumPerCluster`** – number of DataNodes per cluster.  
- **`ClusterNum`** – number of clusters.  
- **`CoordinatorIP` / `CoordinatorPort`** – address and port of the Coordinator service.  
- **`CodeType`** – coding scheme:
  - `"UniformLRC"`, `"ShuffledUniformLRC"`.   
- **`k` / `r` / `z`**:
  - `k`: number of data blocks per stripe  
  - `r`: number of global parity blocks  
  - `z`: number of local groups  
- **`CodingMode`** – high-level mode (e.g., `"CacheMode"`, `"ReplicationMode"`, `"ElasticMode"`).  
- **`ObjectPlaceMode`** – object placement policy (e.g., `"OrderedPlacement"`, `"GreedyPlacement"`).

These parameters are validated in `Config::validateConfig()` and used by the coordinator for stripe layout.

### 2. `project/config/clusterInformation.xml`

Describes the cluster topology:

- `<cluster id="X" proxy="IP:PORT">` – defines one cluster and its proxy address.
- `<datanode uri="IP:PORT" />` – defines each DataNode address in the cluster.

Proxy and DataNode processes should be started with `ip:port` arguments that match the entries in this file.

---

## Running the Components (no scripts)

Assume you are in `project/cmake/build` and configuration files are prepared.

- **Coordinator**

  ```bash
  ./run_coordinator
  ```

  The process derives paths to:
  - `config/clusterInformation.xml`
  - `config/parameterConfiguration.xml`

- **Proxy**

  One proxy per cluster. For example:

  ```bash
  ./run_proxy 10.10.1.3:50405
  ./run_proxy 10.10.1.4:50405
  ```

  The argument must match the corresponding `proxy="IP:PORT"` in `clusterInformation.xml`.

- **DataNode**

  One per `<datanode uri="IP:PORT" />` entry. For example:

  ```bash
  ./run_datanode 10.10.1.3:17600
  ./run_datanode 10.10.1.3:17601
  # ...
  ```

- **Client (`main_client`)**

  After Coordinator, all proxies, and DataNodes are up:

  ```bash
  ./main_client
  ```

  The program derives the path to `project/config/parameterConfiguration.xml`, constructs an `ECProject::Client` using `CoordinatorIP:CoordinatorPort` from the config, and calls:
  - `sayHelloToCoordinatorByGrpc(...)` to check connectivity.
  - `get_parameters()` to retrieve `(k, r, z, block_size, code_type)` used by the test logic.

---

## Tests in `main_client`

`project/run_cpp/main_client.cpp` contains several commented-out test blocks that can be enabled as needed:

- **Bulk write test**  
  - Iterates over multiple objects with different sizes.  
  - Allocates buffers and calls `client.upload_object(object_id, data, object_size)`.  
  - Prints upload size and success/failure.

- **Recovery test**  
  - Uploads a single object.  
  - For each data block index, calls `client.recovery(stripe_id, failed_block_id)`.  
  - Measures recovery time for each block and computes average / max / min.

- **Write performance test**  
  - Runs several rounds of uploading a fixed batch of objects.  
  - Measures per-round elapsed time and computes:
    - Average / max / min write latency.  
    - Average / max / min write throughput (MB/s).

- **Read performance test**  
  - Assumes the corresponding objects have already been written.  
  - Runs several rounds of `client.get_object(object_id, block_cnt)` calls.  
  - Measures total read time and computes read latency and throughput.

- **IBM workload replay**  
  - Reads `trace/IBM_put_post.txt` as input.  
  - Maps each `REST.PUT.OBJECT` entry and block count to an `upload_object` call with a generated object key and size.  
  - Records per-request upload time and writes all times to `trace/IBM_work_output.txt`.