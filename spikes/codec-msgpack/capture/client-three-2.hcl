# client-three.hcl for the second client (client-interop.sh ronin-3).
data_dir  = "/tmp/nomad"
bind_addr = "0.0.0.0"
advertise {
  http = "10.89.77.31:4646"
  rpc  = "10.89.77.31:4647"
}
client {
  enabled           = true
  servers           = ["10.89.77.10:4647", "10.89.77.11:4647", "10.89.77.12:4647"]
  cpu_total_compute = 4000
  # The internal network has no default route to find the interface by.
  network_interface = "eth0"
}
plugin "raw_exec" {
  config {
    enabled = true
  }
}
