# server.hcl for three servers (servers_up in isolated.sh). Each advertises its
# own address, not a proxy, so that Raft goes through none.
data_dir  = "/tmp/nomad"
bind_addr = "0.0.0.0"
advertise {
  rpc  = "{{ GetInterfaceIP \"eth0\" }}:4647"
  http = "{{ GetInterfaceIP \"eth0\" }}:4646"
  serf = "{{ GetInterfaceIP \"eth0\" }}:4648"
}
server {
  enabled          = true
  bootstrap_expect = 3
  server_join {
    retry_join     = ["10.89.77.10", "10.89.77.11", "10.89.77.12"]
    retry_interval = "2s"
  }
}
