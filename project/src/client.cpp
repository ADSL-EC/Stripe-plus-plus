#include "client.h"
#include "coordinator.grpc.pb.h"

#include <asio.hpp>
#include <thread>
#include <assert.h>
#include <chrono>
#include "ec_encoder.h"
namespace ECProject
{
  std::string Client::sayHelloToCoordinatorByGrpc(std::string hello)
  {
    coordinator_proto::RequestToCoordinator request;
    request.set_name(hello);
    coordinator_proto::ReplyFromCoordinator reply;
    grpc::ClientContext context;
    grpc::Status status = m_coordinator_ptr->sayHelloToCoordinator(&context, request, &reply);
    if (status.ok())
    {
      return reply.message();
    }
    else
    {
      std::cout << status.error_code() << ": " << status.error_message()
                << std::endl;
      return "RPC failed";
    }
  }
  // grpc, set the parameters stored in the variable of m_encode_parameters in coordinator
  bool Client::SetParameterByGrpc(ECSchema input_ecschema)
  {
    int k = input_ecschema.k_datablock;
    int l = input_ecschema.l_localparityblock;
    int g_m = input_ecschema.g_m_globalparityblock;
    int b = input_ecschema.b_datapergroup;
    EncodeType encodetype = input_ecschema.encodetype;
    int m = b % (g_m + 1);
    if (b != k / l || (m != 0 && encodetype == Azure_LRC && g_m % m != 0))
    {
      std::cout << "Set parameters failed! Illegal parameters!" << std::endl;
      exit(0);
    }
    coordinator_proto::Parameter parameter;
    parameter.set_partial_decoding((int)input_ecschema.partial_decoding);
    parameter.set_encodetype(encodetype);
    parameter.set_s_stripe_placementtype(input_ecschema.s_stripe_placementtype);
    parameter.set_m_stripe_placementtype(input_ecschema.m_stripe_placementtype);
    parameter.set_k_datablock(k);
    parameter.set_l_localparityblock(l);
    parameter.set_g_m_globalparityblock(g_m);
    parameter.set_b_datapergroup(b);
    parameter.set_x_stripepermergegroup(input_ecschema.x_stripepermergegroup);
    grpc::ClientContext context;
    coordinator_proto::RepIfSetParaSuccess reply;
    grpc::Status status = m_coordinator_ptr->setParameter(&context, parameter, &reply);
    if (status.ok())
    {
      return reply.ifsetparameter();
    }
    else
    {
      std::cout << status.error_code() << ": " << status.error_message() << std::endl;
      return false;
    }
  }

  void Client::split_for_append_data_and_parity(const coordinator_proto::ReplyProxyIPsPorts *reply_proxy_ips_ports, const std::vector<char *> &cluster_slice_data, const std::vector<std::vector<int>> &node_slice_sizes_per_cluster, const std::vector<int> &modified_data_block_nums_per_cluster, std::vector<char *> &data_ptr_array, std::vector<char *> &global_parity_ptr_array, std::vector<char *> &local_parity_ptr_array)
  {
    for (int i = 0; i < cluster_slice_data.size(); i++)
    {
      std::vector<size_t> node_slice_sizes(node_slice_sizes_per_cluster[i].begin(), node_slice_sizes_per_cluster[i].end());
      std::vector<char *> node_slices = m_toolbox->splitCharPointer(cluster_slice_data[i], static_cast<size_t>(reply_proxy_ips_ports->cluster_slice_sizes(i)), node_slice_sizes);
      if (modified_data_block_nums_per_cluster[i] > 0)
      {
        data_ptr_array.insert(data_ptr_array.end(), node_slices.begin(), node_slices.begin() + modified_data_block_nums_per_cluster[i]);
      }
      global_parity_ptr_array.insert(global_parity_ptr_array.end(), node_slices.begin() + modified_data_block_nums_per_cluster[i], node_slices.begin() + modified_data_block_nums_per_cluster[i] + (m_sys_config->r / m_sys_config->z));
      local_parity_ptr_array.insert(local_parity_ptr_array.end(), node_slices.begin() + modified_data_block_nums_per_cluster[i] + (m_sys_config->r / m_sys_config->z), node_slices.end());
    }
  }

  void Client::async_append_to_proxies(char *cluster_slice_data, std::string append_key, int cluster_slice_size, std::string proxy_ip, int proxy_port, int index, bool *if_commit_arr)
  {
    // std::cout << "[Append174] Appending size " << cluster_slice_size << " to proxy_address:" << proxy_ip << ":" << proxy_port << std::endl;
    asio::io_context io_context;
    asio::error_code error;
    asio::ip::tcp::resolver resolver(io_context);
    asio::ip::tcp::resolver::results_type endpoints =
        resolver.resolve(proxy_ip, std::to_string(proxy_port));
    asio::ip::tcp::socket sock_data(io_context);
    asio::connect(sock_data, endpoints);

    asio::write(sock_data, asio::buffer(cluster_slice_data, cluster_slice_size), error);
    asio::error_code ignore_ec;
    sock_data.shutdown(asio::ip::tcp::socket::shutdown_send, ignore_ec);
    sock_data.close(ignore_ec);

    // check if metadata is saved successfully
    grpc::ClientContext check_commit;
    coordinator_proto::AskIfSuccess request;
    request.set_key(append_key);
    OpperateType opp = APPEND;
    request.set_opp(opp);
    coordinator_proto::RepIfSuccess reply;
    grpc::Status status;
    status = m_coordinator_ptr->checkCommitAbort(&check_commit, request, &reply);
    if (status.ok())
    {
      if (reply.ifcommit())
      {
        if_commit_arr[index] = true;
      }
      else
      {
        std::cout << "[APPEND205] " << append_key << " not commit!!!!!" << " cluster_slice_size: " << cluster_slice_size << " proxy_ip: " << proxy_ip << " proxy_port: " << proxy_port << std::endl;
      }
    }
    else
    {
      std::cout << "[APPEND210] " << append_key << " Fail to check!!!!!" << " cluster_slice_size: " << cluster_slice_size << " proxy_ip: " << proxy_ip << " proxy_port: " << proxy_port << std::endl;
    }
  }

  void Client::get_cached_parity_slices(std::vector<char *> &global_parity_ptr_array, std::vector<char *> &local_parity_ptr_array, const int parity_slice_size, const int parity_slice_offset)
  {
    assert(global_parity_ptr_array.size() == m_sys_config->r);
    assert(local_parity_ptr_array.size() == m_sys_config->z);
    for (int i = 0; i < global_parity_ptr_array.size(); i++)
    {
      memcpy(global_parity_ptr_array[i], m_cached_buffer[i] + parity_slice_offset, parity_slice_size);
    }
    for (int i = 0; i < local_parity_ptr_array.size(); i++)
    {
      memcpy(local_parity_ptr_array[i], m_cached_buffer[i + m_sys_config->r] + parity_slice_offset, parity_slice_size);
    }
  }

  void Client::cache_latest_parity_slices(std::vector<char *> &global_parity_ptr_array, std::vector<char *> &local_parity_ptr_array, const int parity_slice_size, const int parity_slice_offset)
  {
    for (int i = 0; i < global_parity_ptr_array.size(); i++)
    {
      memcpy(m_cached_buffer[i] + parity_slice_offset, global_parity_ptr_array[i], parity_slice_size);
    }
    for (int i = 0; i < local_parity_ptr_array.size(); i++)
    {
      memcpy(m_cached_buffer[i + m_sys_config->r] + parity_slice_offset, local_parity_ptr_array[i], parity_slice_size);
    }
  }

  std::vector<int> Client::get_data_block_num_per_group(int k, int r, int z, std::string code_type)
  {
    std::vector<int> data_block_num_per_group;
    if (code_type == "AzureLRC")
    {
      for (int i = 0; i < z; i++)
      {
        data_block_num_per_group.push_back((k / z));
      }
      data_block_num_per_group.push_back(0);
    }
    else if (code_type == "OptimalLRC")
    {
      int group_size = r + 1;
      int local_group_size = (k / z);
      int group_num_of_one_local_group = local_group_size / group_size + 1;
      int group_num = z * group_num_of_one_local_group + 1;
      for (int i = 0; i < group_num - 1; i++)
      {
        if ((i + 1) % group_num_of_one_local_group)
        {
          data_block_num_per_group.push_back(group_size);
        }
        else
        {
          data_block_num_per_group.push_back(local_group_size % group_size);
        }
      }
      data_block_num_per_group.push_back(0);
    }
    else if (code_type == "UniformLRC")
    {
      for(int i = 0; i < z -1; i++){
        data_block_num_per_group.push_back((k+r) / z);
      }
      data_block_num_per_group.push_back(0);
    }
    return data_block_num_per_group;
  }

  std::vector<int> Client::get_global_parity_block_num_per_group(int k, int r, int z, std::string code_type)
  {
    std::vector<int> global_pairty_block_num_per_group;
    if (code_type == "AzureLRC")
    {
      for (int i = 0; i < z; i++)
      {
        global_pairty_block_num_per_group.push_back(0);
      }
      global_pairty_block_num_per_group.push_back(r);
    }
    else if (code_type == "OptimalLRC")
    {
      int group_size = r + 1;
      int local_group_size = (k / z);
      int group_num_of_one_local_group = local_group_size / group_size + 1;
      int group_num = z * group_num_of_one_local_group + 1;
      for (int i = 0; i < group_num - 1; i++)
      {
        global_pairty_block_num_per_group.push_back(0);
      }
      global_pairty_block_num_per_group.push_back(r);
    }
    else if (code_type == "UniformLRC")
    {
      for(int i = 0; i < z - 1; i++){
        global_pairty_block_num_per_group.push_back(0);
      }
      global_pairty_block_num_per_group.push_back(r);
    }
    return global_pairty_block_num_per_group;
  }

  std::vector<int> Client::get_local_parity_block_num_per_group(int k, int r, int z, std::string code_type)
  {
    std::vector<int> local_parity_block_num_per_group;
    if (code_type == "AzureLRC")
    {
      for (int i = 0; i < z; i++)
      {
        local_parity_block_num_per_group.push_back(1);
      }
      local_parity_block_num_per_group.push_back(0);
    }
    else if (code_type == "OptimalLRC")
    {
      int group_size = r + 1;
      int local_group_size = (k / z);
      int group_num_of_one_local_group = local_group_size / group_size + 1;
      int group_num = z * group_num_of_one_local_group + 1;
      for (int i = 0; i < group_num - 1; i++)
      {
        if ((i + 1) % group_num_of_one_local_group)
        {
          local_parity_block_num_per_group.push_back(0);
        }
        else
        {
          local_parity_block_num_per_group.push_back(1);
        }
      }
      local_parity_block_num_per_group.push_back(0);
    }
    else if (code_type == "UniformLRC")
    {
      for (int i = 0; i < z; i++)
      {
        local_parity_block_num_per_group.push_back(1);
      }
    }
    return local_parity_block_num_per_group;
  }

  void Client::split_for_set_data_and_parity(const coordinator_proto::ReplyProxyIPsPorts *reply_proxy_ips_ports, const std::vector<char *> &cluster_slice_data, const std::vector<int> &data_block_num_per_group, const std::vector<int> &global_parity_block_num_per_group, const std::vector<int> &local_parity_block_num_per_group, std::vector<char *> &data_ptr_array, std::vector<char *> &global_parity_ptr_array, std::vector<char *> &local_parity_ptr_array)
  {
    for (int i = 0; i < cluster_slice_data.size(); i++)
    {
      std::vector<size_t> node_slice_sizes(data_block_num_per_group[i] + global_parity_block_num_per_group[i] + local_parity_block_num_per_group[i], m_sys_config->BlockSize);
      std::vector<char *> node_slices = m_toolbox->splitCharPointer(cluster_slice_data[i], reply_proxy_ips_ports->cluster_slice_sizes(i), node_slice_sizes);
      data_ptr_array.insert(data_ptr_array.end(), node_slices.begin(), node_slices.begin() + data_block_num_per_group[i]);
      global_parity_ptr_array.insert(global_parity_ptr_array.end(), node_slices.begin() + data_block_num_per_group[i], node_slices.begin() + data_block_num_per_group[i] + global_parity_block_num_per_group[i]);
      local_parity_ptr_array.insert(local_parity_ptr_array.end(), node_slices.begin() + data_block_num_per_group[i] + global_parity_block_num_per_group[i], node_slices.begin() + data_block_num_per_group[i] + global_parity_block_num_per_group[i] + local_parity_block_num_per_group[i]);
    }
  }

  // upload an object, for stripe++
  bool Client::upload_object(const std::string &object_id, std::unique_ptr<char[]> data, size_t data_size)
  {
    std::string coding_mode = m_sys_config->CodingMode;
    if(coding_mode == "ElasticMode"){
      grpc::ClientContext context;
      coordinator_proto::RequestProxyIPPort request;
      coordinator_proto::ReplyProxyIPsPorts reply;
      request.set_key(object_id);
      request.set_valuesizebytes(data_size);
      grpc::Status status;
      status = m_coordinator_ptr->uploadObjectValue(&context, request, &reply);
      if (!status.ok())
      {
        std::cout << "[UPLOAD_OBJECT] upload data failed!" << std::endl;
        return false;
      }
      int cluster_num = reply.group_ids_size();
      int block_num = reply.block_ids_size();
      int data_block_num = reply.data_block_ids_size();
      int parity_num = m_sys_config->r + m_sys_config->z;
      std::unique_ptr<char[]> parity_blocks = std::make_unique<char[]>(parity_num * m_sys_config->BlockSize);
      std::vector<int> object_to_data_blockids;
      std::unordered_map<int, int> data_block_id_to_index;
      for(int i = 0; i < data_block_num; i++){
        object_to_data_blockids.push_back(reply.data_block_ids(i));
        data_block_id_to_index[reply.data_block_ids(i)] = i; // map the block id to the object ptr index
      }
      std::vector<int> block_cnt_for_each_cluster(cluster_num, 0);
      for(int i = 0; i < reply.cluster_slice_sizes_size(); i++)
      {
        block_cnt_for_each_cluster[i] = reply.cluster_slice_sizes(i) / m_sys_config->BlockSize;
      }
      // split the data into blocks, partial encoding
      std::vector<char *> data_ptr_array(data_size / m_sys_config->BlockSize);
      std::vector<char *> parity_ptr_array(parity_num);
      for(int i = 0; i < data_size / m_sys_config->BlockSize; i++){
        data_ptr_array[i] = data.get() + i * m_sys_config->BlockSize; // data blocks
      }
      for(int i = 0; i < parity_num; i++){
        parity_ptr_array[i] = parity_blocks.get() + i * m_sys_config->BlockSize;
      }
      if(m_sys_config -> CodeType == "ShuffledUniformLRC")
        ECProject::partial_encode_shuffled_uniform_lrc(m_sys_config->k, m_sys_config->r, m_sys_config->z, object_to_data_blockids.size(), object_to_data_blockids, 
          reinterpret_cast<unsigned char **>(data_ptr_array.data()), reinterpret_cast<unsigned char **>(parity_ptr_array.data()), m_sys_config->BlockSize);
      else if(m_sys_config -> CodeType == "UniformLRC")
        ECProject::partial_encode_uniform_lrc(m_sys_config->k, m_sys_config->r, m_sys_config->z, object_to_data_blockids.size(), object_to_data_blockids, 
          reinterpret_cast<unsigned char **>(data_ptr_array.data()), reinterpret_cast<unsigned char **>(parity_ptr_array.data()), m_sys_config->BlockSize);
      else{
        std::cout << "Unsupported Code Type!" << std::endl;
        return false;
      }        
      std::cout << "Encoding done" << std::endl;
      // upload to proxies
      std::vector<std::vector<int>> block_ids_for_each_proxy(cluster_num);
      for(int i = 0, cur = 0; i < reply.group_ids_size(); i++){
        for(int j = 0; j < block_cnt_for_each_cluster[i]; j++){
          block_ids_for_each_proxy[i].push_back(reply.block_ids(cur++));
        }
      }
      char *full_data_ptr[block_num];
      std::unordered_map<int, int> block_id_to_ptr_offset;
      for(int i = 0; i < block_num; i++){
        if(reply.block_ids(i) >= m_sys_config->k)
        {
          full_data_ptr[i] = parity_blocks.get() + (reply.block_ids(i) - m_sys_config->k) * m_sys_config->BlockSize; // parity blocks
        }
        else{
          full_data_ptr[i] = data.get() + data_block_id_to_index[reply.block_ids(i)] * m_sys_config->BlockSize; // data blocks
        }
        block_id_to_ptr_offset[reply.block_ids(i)] = i; // map the block id to the pointer offset
      }
      std::cout << "Connecting to proxies..." << std::endl;
      std::vector<std::thread> upload_threads;
      auto upload_func = [&](int cluster_id) {
        asio::io_context io_context;
        asio::error_code error;
        asio::ip::tcp::resolver resolver(io_context);
        asio::ip::tcp::resolver::results_type endpoints =
            resolver.resolve(reply.proxyips(cluster_id), std::to_string(reply.proxyports(cluster_id)));
        asio::ip::tcp::socket sock_data(io_context);
        asio::connect(sock_data, endpoints);

        for (int block_id : block_ids_for_each_proxy[cluster_id])
        {
          asio::write(sock_data, asio::buffer(full_data_ptr[block_id_to_ptr_offset[block_id]], m_sys_config->BlockSize), error);
        }
        sock_data.shutdown(asio::ip::tcp::socket::shutdown_send, error);
        sock_data.close(error);
      };
      for (int i = 0; i < cluster_num; i++)
      {
        upload_threads.push_back(std::thread(upload_func, i));
      }
      for (auto &thread : upload_threads)
      {
        thread.join();
      }
      std::cout << "Uploading Object done" << std::endl;
      return status.ok();
    }
    else if(coding_mode == "CacheMode"){
      grpc::ClientContext context;
      coordinator_proto::RequestProxyIPPort request;
      coordinator_proto::ReplyProxyIPsPorts reply;
      request.set_key(object_id);
      request.set_valuesizebytes(data_size);
      grpc::Status status;
      status = m_coordinator_ptr->uploadObjectValue(&context, request, &reply);
      if (!status.ok())
      {
        std::cout << "[UPLOAD_OBJECT] upload data failed!" << std::endl;
        return false;
      }
      int cluster_num = reply.group_ids_size();
      int block_num = reply.block_ids_size();
      int parity_num = m_sys_config->r + m_sys_config->z;
      std::unique_ptr<char[], decltype(&std::free)> parity_blocks(
        static_cast<char*>(std::aligned_alloc(32, parity_num * m_sys_config->BlockSize)), 
        &std::free
      );
      int data_block_num = reply.data_block_ids_size();
      std::vector<int> object_to_data_blockids;
      std::unordered_map<int, int> data_block_id_to_index;
      for(int i = 0; i < data_block_num; i++){
        object_to_data_blockids.push_back(reply.data_block_ids(i));
        data_block_id_to_index[reply.data_block_ids(i)] = i; // map the block id to the object ptr index
      }
      std::vector<int> block_cnt_for_each_cluster(cluster_num, 0);
      for(int i = 0; i < reply.cluster_slice_sizes_size(); i++)
      {
        block_cnt_for_each_cluster[i] = reply.cluster_slice_sizes(i) / m_sys_config->BlockSize;
      }
      // split the data into blocks, partial encoding
      std::vector<char *> data_ptr_array(data_size / m_sys_config->BlockSize);
      std::vector<char *> parity_ptr_array(parity_num);
      for(int i = 0; i < data_size / m_sys_config->BlockSize; i++){
        data_ptr_array[i] = data.get() + i * m_sys_config->BlockSize; // data blocks
      }
      for(int i = 0; i < parity_num; i++){
        parity_ptr_array[i] = parity_blocks.get() + i * m_sys_config->BlockSize;
      }
      if(m_sys_config -> CodeType == "ShuffledUniformLRC")
        ECProject::partial_encode_shuffled_uniform_lrc(m_sys_config->k, m_sys_config->r, m_sys_config->z, object_to_data_blockids.size(), object_to_data_blockids, 
          reinterpret_cast<unsigned char **>(data_ptr_array.data()), reinterpret_cast<unsigned char **>(parity_ptr_array.data()), m_sys_config->BlockSize);
      else if(m_sys_config -> CodeType == "UniformLRC")
        ECProject::partial_encode_uniform_lrc(m_sys_config->k, m_sys_config->r, m_sys_config->z, object_to_data_blockids.size(), object_to_data_blockids, 
          reinterpret_cast<unsigned char **>(data_ptr_array.data()), reinterpret_cast<unsigned char **>(parity_ptr_array.data()), m_sys_config->BlockSize);
      else{
        std::cout << "Unsupported Code Type!" << std::endl;
        return false;
      }        
      //implementation for cache XOR
      char *parity_cache = static_cast<char*>(std::aligned_alloc(32, parity_num * m_sys_config->BlockSize));
      memcpy(parity_cache, m_pre_allocated_buffer, parity_num * m_sys_config->BlockSize);
      void *xor_vect[3] = {parity_cache, parity_blocks.get(), m_pre_allocated_buffer};
      xor_avx(3, parity_num * m_sys_config->BlockSize, static_cast<void **>(xor_vect));
      delete[] parity_cache;
      std::cout << "Encoding done" << std::endl;
      // upload to proxies
      std::vector<std::vector<int>> block_ids_for_each_proxy(cluster_num);
      for(int i = 0, cur = 0; i < reply.group_ids_size(); i++){
        for(int j = 0; j < block_cnt_for_each_cluster[i]; j++){
          block_ids_for_each_proxy[i].push_back(reply.block_ids(cur++));
        }
      }
      char *full_data_ptr[block_num];
      std::unordered_map<int, int> block_id_to_ptr_offset;
      for(int i = 0; i < block_num; i++){
        if(reply.block_ids(i) >= m_sys_config->k)
        {
          full_data_ptr[i] = m_pre_allocated_buffer + (reply.block_ids(i) - m_sys_config->k) * m_sys_config->BlockSize; // parity blocks
        }
        else{
          full_data_ptr[i] = data.get() + data_block_id_to_index[reply.block_ids(i)] * m_sys_config->BlockSize; // data blocks
        }
        block_id_to_ptr_offset[reply.block_ids(i)] = i; // map the block id to the pointer offset
      }
      std::cout << "Connecting to proxies..." << std::endl;
      std::vector<std::thread> upload_threads;
      auto upload_func = [&](int cluster_id) {
        asio::io_context io_context;
        asio::error_code error;
        asio::ip::tcp::resolver resolver(io_context);
        asio::ip::tcp::resolver::results_type endpoints =
            resolver.resolve(reply.proxyips(cluster_id), std::to_string(reply.proxyports(cluster_id)));
        asio::ip::tcp::socket sock_data(io_context);
        asio::connect(sock_data, endpoints);

        for (int block_id : block_ids_for_each_proxy[cluster_id])
        {
          asio::write(sock_data, asio::buffer(full_data_ptr[block_id_to_ptr_offset[block_id]], m_sys_config->BlockSize), error);
        }
        sock_data.shutdown(asio::ip::tcp::socket::shutdown_send, error);
        sock_data.close(error);
      };
      for (int i = 0; i < cluster_num; i++)
      {
        upload_threads.push_back(std::thread(upload_func, i));
      }
      for (auto &thread : upload_threads)
      {
        thread.join();
      }
      std::cout << "Uploading Object done" << std::endl;
      return status.ok();
    }
    else if(coding_mode == "ReplicationMode"){
      grpc::ClientContext context;
      coordinator_proto::RequestProxyIPPort request;
      coordinator_proto::ReplyProxyIPsPorts reply;
      request.set_key(object_id);
      request.set_valuesizebytes(data_size);
      grpc::Status status;
      status = m_coordinator_ptr->uploadObjectValue(&context, request, &reply);
      if (!status.ok())
      {
        std::cout << "[UPLOAD_OBJECT] upload data failed!" << std::endl;
        return false;
      }
      int cluster_num = reply.group_ids_size();
      std::vector<int> object_to_data_blockids;
      std::unordered_map<int, int> data_block_id_to_idx;
      std::unordered_map<int, int> block_id_to_ptr_offset;
      for(int i = 0; i < reply.data_block_ids_size(); i++){
          object_to_data_blockids.push_back(reply.data_block_ids(i));
          data_block_id_to_idx[reply.data_block_ids(i)] = i; // map the block id to the index
      }
      std::vector<int> block_cnt_for_each_cluster(cluster_num, 0);
      for(int i = 0; i < reply.cluster_slice_sizes_size(); i++)
      {
        block_cnt_for_each_cluster[i] = reply.cluster_slice_sizes(i) / m_sys_config->BlockSize;
      }
      // upload to proxies
      std::vector<std::vector<int>> block_ids_for_each_proxy(cluster_num);
      for(int i = 0, cur = 0; i < reply.group_ids_size(); i++){
        for(int j = 0; j < block_cnt_for_each_cluster[i]; j++){
          block_ids_for_each_proxy[i].push_back(reply.block_ids(cur++));
        }
      }
      char *full_data_ptr[reply.data_block_ids_size()];

      for(int i = 0; i < reply.data_block_ids_size(); i++){
        full_data_ptr[i] = data.get() + data_block_id_to_idx[reply.block_ids(i)] * m_sys_config->BlockSize; // data blocks
        block_id_to_ptr_offset[reply.block_ids(i)] = i; // map the block id to the pointer offset
      }
      std::cout << "Connecting to proxies..." << std::endl;
      std::vector<std::thread> upload_threads;
      auto upload_func = [&](int cluster_id) {
        asio::io_context io_context;
        asio::error_code error;
        asio::ip::tcp::resolver resolver(io_context);
        asio::ip::tcp::resolver::results_type endpoints =
            resolver.resolve(reply.proxyips(cluster_id), std::to_string(reply.proxyports(cluster_id)));
        asio::ip::tcp::socket sock_data(io_context);
        asio::connect(sock_data, endpoints);

        for (int block_id : block_ids_for_each_proxy[cluster_id])
        {
          asio::write(sock_data, asio::buffer(full_data_ptr[block_id_to_ptr_offset[block_id]], m_sys_config->BlockSize), error);
        }
        sock_data.shutdown(asio::ip::tcp::socket::shutdown_send, error);
        sock_data.close(error);
      };
      for (int i = 0; i < cluster_num; i++)
      {
        upload_threads.push_back(std::thread(upload_func, i));
      }
      for (auto &thread : upload_threads)
      {
        thread.join();
      }
      std::cout << "Uploading Object done" << std::endl;
      return status.ok();
    }
    else{
      std::cout << "Unsupported Coding Mode!" << std::endl;
      return false;
    }
  }

  // add a stripe each time
  bool Client::set() // implementation for shuffled uniform lrc
  {
    grpc::ClientContext get_proxy_ip_port;
    coordinator_proto::RequestProxyIPPort request;
    coordinator_proto::ReplyProxyIPsPorts reply;
    request.set_key(m_clientID);
    request.set_valuesizebytes(static_cast<size_t>(m_sys_config->BlockSize) *static_cast<size_t>(m_sys_config->k));
    grpc::Status status = m_coordinator_ptr->uploadSetValue(&get_proxy_ip_port, request, &reply);

    if (!status.ok())
    {
      std::cout << "[SET402] upload data failed!" << std::endl;
      return false;
    }
    else
    {
      std::vector<std::thread> threads;
      std::vector<char *> cluster_slice_data = m_toolbox->splitCharPointer(m_pre_allocated_buffer, &reply);
      std::unique_ptr<bool[]> if_commit_arr(new bool[reply.append_keys_size()]);
      std::fill_n(if_commit_arr.get(), reply.append_keys_size(), false);

      assert(m_sys_config->CodeType == "OptimalLRC" || m_sys_config->CodeType == "UniformLRC" || m_sys_config->CodeType == "AzureLRC");
      std::vector<int> data_block_num_per_group = get_data_block_num_per_group(m_sys_config->k, m_sys_config->r, m_sys_config->z, m_sys_config->CodeType);
      std::vector<int> global_parity_block_num_per_group = get_global_parity_block_num_per_group(m_sys_config->k, m_sys_config->r, m_sys_config->z, m_sys_config->CodeType);
      std::vector<int> local_parity_block_num_per_group = get_local_parity_block_num_per_group(m_sys_config->k, m_sys_config->r, m_sys_config->z, m_sys_config->CodeType);
      std::vector<char *> data_ptr_array, global_parity_ptr_array, local_parity_ptr_array;
      split_for_set_data_and_parity(&reply, cluster_slice_data, data_block_num_per_group, global_parity_block_num_per_group, local_parity_block_num_per_group, data_ptr_array, global_parity_ptr_array, local_parity_ptr_array);
      std::vector<char *> parity_ptr_array;
      parity_ptr_array.insert(parity_ptr_array.end(), global_parity_ptr_array.begin(), global_parity_ptr_array.end());
      parity_ptr_array.insert(parity_ptr_array.end(), local_parity_ptr_array.begin(), local_parity_ptr_array.end());
      if (m_sys_config->CodeType == "OptimalLRC")
      {
        //ECProject::encode_optimal_lrc(m_sys_config->k, m_sys_config->r, m_sys_config->z, reinterpret_cast<unsigned char **>(data_ptr_array.data()), reinterpret_cast<unsigned char **>(global_parity_ptr_array.data()), reinterpret_cast<unsigned char **>(local_parity_ptr_array.data()), m_sys_config->BlockSize);
        ECProject::encode_optimal_lrc(m_sys_config->k, m_sys_config->r, m_sys_config->z, reinterpret_cast<unsigned char **>(data_ptr_array.data()), reinterpret_cast<unsigned char **>(parity_ptr_array.data()), m_sys_config->BlockSize);
      }
      else if (m_sys_config->CodeType == "UniformLRC")
      {
        //ECProject::encode_uniform_lrc(m_sys_config->k, m_sys_config->r, m_sys_config->z, reinterpret_cast<unsigned char **>(data_ptr_array.data()), reinterpret_cast<unsigned char **>(global_parity_ptr_array.data()), reinterpret_cast<unsigned char **>(local_parity_ptr_array.data()), m_sys_config->BlockSize);
        ECProject::encode_uniform_lrc(m_sys_config->k, m_sys_config->r, m_sys_config->z, reinterpret_cast<unsigned char **>(data_ptr_array.data()), reinterpret_cast<unsigned char **>(parity_ptr_array.data()), m_sys_config->BlockSize);
      }
      else if (m_sys_config->CodeType == "AzureLRC")
      {
        //ECProject::encode_azure_lrc(m_sys_config->k, m_sys_config->r, m_sys_config->z, reinterpret_cast<unsigned char **>(data_ptr_array.data()), reinterpret_cast<unsigned char **>(global_parity_ptr_array.data()), reinterpret_cast<unsigned char **>(local_parity_ptr_array.data()), m_sys_config->BlockSize);
        ECProject::encode_azure_lrc(m_sys_config->k, m_sys_config->r, m_sys_config->z, reinterpret_cast<unsigned char **>(data_ptr_array.data()), reinterpret_cast<unsigned char **>(parity_ptr_array.data()), m_sys_config->BlockSize);
      }
      for (int i = 0; i < reply.append_keys_size(); i++)
      {
        threads.push_back(std::thread(&Client::async_append_to_proxies,
                                      this, cluster_slice_data[i], reply.append_keys(i), reply.cluster_slice_sizes(i), reply.proxyips(i), reply.proxyports(i), i, if_commit_arr.get()));
      }
      for (auto &thread : threads)
      {
        thread.join();
      }

      // check if all appends are successful
      bool all_true = std::all_of(if_commit_arr.get(), if_commit_arr.get() + reply.append_keys_size(), [](bool val)
                                  { return val == true; });

      if (all_true)
      {
        std::cout << "[SET437] Client " << m_clientID << " set successfully!" << std::endl;
        return true;
      }
      else
      {
        std::cout << "[SET441] Client " << m_clientID << " set failed!" << std::endl;
        return false;
      }
    }

    return false;
  }

  std::shared_ptr<char[]> Client::get_degraded_read_block(int stripe_id, int failed_block_id)
  {
    unsigned int block_size = m_sys_config->BlockSize;
    grpc::ClientContext context;
    coordinator_proto::KeyAndClientIP request;
    request.set_key(std::to_string(stripe_id) + "_" + std::to_string(failed_block_id));
    request.set_clientip(m_clientIPForGet);
    request.set_clientport(m_clientPortForGet);
    coordinator_proto::DegradedReadReply reply;
    std::thread t([&context, &request, &reply, this]() {
      grpc::Status status = m_coordinator_ptr->getDegradedReadBlock(&context, request, &reply);
      if (!status.ok())
      {
        std::cout << "[Client] degraded read failed!" << std::endl;
      }
    });
    asio::ip::tcp::socket socket(io_context);
    acceptor.accept(socket);
    asio::error_code error;
    std::shared_ptr<char[]> buf(new char[block_size]);
    //std::cout << "start to read" << std::endl;
    size_t len = asio::read(socket, asio::buffer(buf.get(), block_size), error);
    if(len != block_size){
      std::cout << "[Error] len != block_size: " << len << std::endl;
      return nullptr;
    }
    asio::error_code ignore_ec;
    socket.shutdown(asio::ip::tcp::socket::shutdown_receive, ignore_ec);
    socket.close(ignore_ec); 
    t.join();
    //std::cout << "[Client] degraded read success!" << std::endl;
    return buf;
  }

  bool Client::recovery(int stripe_id, int failed_block_id)
  {
    grpc::ClientContext context;
    coordinator_proto::KeyAndClientIP request;
    request.set_key(std::to_string(stripe_id) + "_" + std::to_string(failed_block_id));
    request.set_clientip(m_clientIPForGet);
    request.set_clientport(m_clientPortForGet);

    coordinator_proto::RecoveryReply reply;
    grpc::Status status = m_coordinator_ptr->getRecovery(&context, request, &reply);

    if (!status.ok())
    {
      std::cout << "[Client] recovery failed!" << std::endl;
      return false;
    }

    return true;
  }

  int Client::recovery_full_node(int node_id){
    grpc::ClientContext context;
    coordinator_proto::NodeIdFromClient request;
    request.set_node_id(node_id);

    coordinator_proto::RepBlockNum reply;
    grpc::Status status = m_coordinator_ptr->fullNodeRecovery(&context, request, &reply);
    if (!status.ok())
    {
      std::cout << "[Client] recovery full node failed!" << std::endl;
      return false;
    }
    return reply.block_num();
  }

  std::shared_ptr<char[]> Client::get(std::string key, size_t &data_size)
  {
    grpc::ClientContext context;
    coordinator_proto::KeyAndClientIP request;
    request.set_key(key);
    request.set_clientip(m_clientIPForGet);
    request.set_clientport(m_clientPortForGet);

    coordinator_proto::ReplyProxyIPsPorts reply;
    //std::cout << "getting stripe" << std::endl;
    grpc::Status status = m_coordinator_ptr->getStripe(&context, request, &reply);
    
    if(!status.ok())
    {
      std::cout << "[Client] get stripe failed!" << std::endl;
      return nullptr;
    }

    int data_block_num = m_sys_config->k;
    int block_size = m_sys_config->BlockSize;
    data_size = static_cast<size_t>(data_block_num) * static_cast<size_t>(block_size);
    
    std::shared_ptr<char[]> data_ptr_array(new char[data_size]);
    
    std::vector<std::thread> threads;
    for(int i = 0; i < data_block_num; i++)
    {
      threads.push_back(std::thread([this, i, data_ptr_array, block_size]() mutable {
        asio::io_context io_context;
        asio::ip::tcp::socket socket_data(io_context);
        this->acceptor.accept(socket_data);
        uint32_t block_id;
        asio::read(socket_data, asio::buffer(&block_id, sizeof(uint32_t)));
        asio::error_code error;
        size_t len = asio::read(socket_data, asio::buffer(data_ptr_array.get() + block_id * static_cast<size_t>(block_size), block_size), error);
        if(len != block_size)
        {
          std::cout << "[Client] get stripe block failed!" << std::endl;
        }
        asio::error_code ignore_ec;
        socket_data.shutdown(asio::ip::tcp::socket::shutdown_receive, ignore_ec);
        socket_data.close(ignore_ec);
      }));
    }
    
    for(auto &thread : threads)
    {
      thread.join();
    }
    
    return data_ptr_array;
  }

  std::shared_ptr<char []> Client::get_object(std::string key, int block_cnt)
  {
    grpc::ClientContext context;
    coordinator_proto::KeyAndClientIP request;
    request.set_key(key);
    request.set_clientip(m_clientIPForGet);
    request.set_clientport(m_clientPortForGet);
    int block_size = m_sys_config->BlockSize;
    coordinator_proto::ReplyProxyIPsPorts reply;
    bool is_get_blocks = false;
    std::thread notify_thread([&context, &request, &reply, this, &is_get_blocks]() {
      grpc::Status status;
      status = m_coordinator_ptr->getObject(&context, request, &reply);
      if (status.ok())
      {
        is_get_blocks = true;
      }
      else
      {
        std::cout << "[Client] get blocks failed!" << std::endl;
      }
    });
    std::shared_ptr<char[]> data_ptr_array(new char[static_cast<size_t>(block_cnt) * m_sys_config->BlockSize]);
    char * data_ptr_array_raw = data_ptr_array.get();
    int num_connections = 0;
    notify_thread.join();
    if (!is_get_blocks)
    {
      std::cout << "[Client] get blocks failed!" << std::endl;
      return nullptr;
    }
    num_connections = reply.proxyips_size();
    if (num_connections <= 0)
    {
      num_connections = block_cnt;
    }
    std::vector<std::thread> threads;
    for (int c = 0; c < num_connections; c++)
    {
      threads.push_back(std::thread([this, data_ptr_array_raw, block_size, block_cnt]() {
        asio::io_context io_context;
        asio::ip::tcp::socket socket_data(io_context);
        this->acceptor.accept(socket_data);
        asio::error_code error;
        while (true)
        {
          uint32_t block_id;
          size_t n = asio::read(socket_data, asio::buffer(&block_id, sizeof(uint32_t)), error);
          if (n == 0 || error)
            break;
          size_t len = asio::read(socket_data, asio::buffer(data_ptr_array_raw + static_cast<size_t>(block_id) * static_cast<size_t>(block_size), block_size), error);
          if (len != static_cast<size_t>(block_size))
            break;
        }
        asio::error_code ignore_ec;
        socket_data.shutdown(asio::ip::tcp::socket::shutdown_receive, ignore_ec);
        socket_data.close(ignore_ec);
      }));
    }
    for (auto &thread : threads)
    {
      thread.join();
    }
    return data_ptr_array;
  }
  
  //for workload
  std::shared_ptr<char[]> Client::get_blocks(int start_block_id, int end_block_id)
  {
    grpc::ClientContext context;
    coordinator_proto::BlockIDsAndClientIP request;
    request.set_start_block_id(start_block_id);
    request.set_end_block_id(end_block_id);
    request.set_clientip(m_clientIPForGet);
    request.set_clientport(m_clientPortForGet);

    coordinator_proto::ReplyProxyIPsPorts reply;
    bool is_get_blocks = false;
    std::thread notify_thread([&context, &request, &reply, this, &is_get_blocks]() {
      grpc::Status status;
      status = m_coordinator_ptr->getBlocks(&context, request, &reply);
      if (status.ok())
      {
        is_get_blocks = true;
      }
      else
      {
        std::cout << "[Client] get blocks failed!" << std::endl;
      }
    });

    int block_num = end_block_id - start_block_id + 1;
    int block_size = m_sys_config->BlockSize;
    //char * data_ptr_array = new char[static_cast<size_t>(block_num) * static_cast<size_t>(block_size)];
    std::shared_ptr<char[]> data_ptr_array(new char[static_cast<size_t>(block_num) * static_cast<size_t>(block_size)]);
    char * data_ptr_array_raw = data_ptr_array.get();
    std::vector<std::thread> threads;
    for(int i = 0; i < block_num; i++)
    {
      threads.push_back(std::thread(([this, &reply, i, data_ptr_array_raw, block_size]()mutable {
        asio::io_context io_context;
        asio::ip::tcp::socket socket_data(io_context);
        this->acceptor.accept(socket_data);
        uint32_t block_id;
        asio::read(socket_data, asio::buffer(&block_id, sizeof(uint32_t)));
        asio::error_code error;
        size_t len = asio::read(socket_data, asio::buffer(data_ptr_array_raw + block_id * static_cast<size_t>(block_size), block_size), error);
        if(len != block_size)
        {
          std::cout << "[Client] get blocks failed!" << std::endl;
        }
        asio::error_code ignore_ec;
        socket_data.shutdown(asio::ip::tcp::socket::shutdown_receive, ignore_ec);
        socket_data.close(ignore_ec);
      })));
    }
    for(auto &thread : threads)
    {
      thread.join();
    }
    notify_thread.join();
    if (!is_get_blocks)
    {
      std::cout << "[Client] get blocks failed!" << std::endl;
      return nullptr;
    }
    //std::cout << "[Client] get blocks success!" << std::endl;
    
    return data_ptr_array;
  }

  /*
    Function: delete
  */
  bool Client::delete_stripe(int stripe_id)
  {
    grpc::ClientContext context;
    coordinator_proto::StripeIdFromClient request;
    request.set_stripe_id(stripe_id);
    coordinator_proto::RepIfDeling reply;
    grpc::Status status = m_coordinator_ptr->delByStripe(&context, request, &reply);
    if (status.ok())
    {
      if (reply.ifdeling())
      {
        std::cout << "[DEL] deleting Stripe " << stripe_id << std::endl;
      }
      else
      {
        std::cout << "[DEL] delete failed!" << std::endl;
      }
    }
    // check if metadata is saved successfully
    grpc::ClientContext check_commit;
    coordinator_proto::AskIfSuccess req;
    req.set_key("");
    ECProject::OpperateType opp = DEL;
    req.set_opp(opp);
    req.set_stripe_id(stripe_id);
    coordinator_proto::RepIfSuccess rep;
    grpc::Status stat;
    stat = m_coordinator_ptr->checkCommitAbort(&check_commit, req, &rep);
    if (stat.ok())
    {
      if (rep.ifcommit())
      {
        return true;
      }
      else
      {
        std::cout << "[DEL] Stripe" << stripe_id << " not delete!!!!!";
      }
    }
    else
    {
      std::cout << "[DEL] Stripe" << stripe_id << " Fail to check!!!!!";
    }
    return false;
  }

  bool Client::delete_all_stripes()
  {
    grpc::ClientContext context;
    coordinator_proto::RepStripeIds rep;
    coordinator_proto::RequestToCoordinator req;
    grpc::Status status = m_coordinator_ptr->listStripes(&context, req, &rep);
    if (status.ok())
    {
      std::cout << "Deleting all stripes!" << std::endl;
      for (int i = 0; i < int(rep.stripe_ids_size()); i++)
      {
        delete_stripe(rep.stripe_ids(i));
      }
      return true;
    }
    return false;
  }

  std::vector<int> Client::get_parameters()
  {
    std::vector<int> parameters;
    parameters.push_back(m_sys_config->k);
    parameters.push_back(m_sys_config->r);
    parameters.push_back(m_sys_config->z);
    parameters.push_back(m_sys_config->BlockSize);
    if(m_sys_config->CodeType == "AzureLRC")
    {
      parameters.push_back(0);
    }
    else if(m_sys_config->CodeType == "OptimalLRC")
    {
      parameters.push_back(1);
    }
    else if(m_sys_config->CodeType == "UniformLRC")
    {
      parameters.push_back(2);
    }
    else if(m_sys_config->CodeType == "ShuffledUniformLRC")
    {
      parameters.push_back(3);
    }
    else
    {
      std::cout << "[Client] CodeType not supported!" << std::endl;
      return {};
    }
    if(m_sys_config->CodingMode == "ReplicationMode")
    {
      parameters.push_back(0);
    }
    else if(m_sys_config->CodingMode == "CacheMode")
    {
      parameters.push_back(1);
    }
    else if(m_sys_config->CodingMode == "ElasticMode")
    {
      parameters.push_back(2);
    }
    else
    {
      std::cout << "[Client] CodingMode not supported!" << std::endl;
      return {};
    }
    return parameters;
  }

  bool Client::decode_test(int stripe_id, int failed_block_id, std::string client_ip, int client_port, double &decode_time)
  {
    grpc::ClientContext context;
    coordinator_proto::KeyAndClientIP request;
    request.set_key(std::to_string(stripe_id) + "_" + std::to_string(failed_block_id));
    request.set_clientip(client_ip);
    request.set_clientport(client_port);

    coordinator_proto::DegradedReadReply reply;
    grpc::Status status = m_coordinator_ptr->decodeTest(&context, request, &reply);
    decode_time = reply.decode_time();
    if (!status.ok())
    {
      std::cout << "[Client] decode test failed!" << std::endl;
      return false;
    }
    return true;
  }
} // namespace ECProject