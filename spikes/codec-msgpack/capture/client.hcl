# Nomad 2.0.7 client for the codec capture: reaches the server only through
# the recording proxy.
data_dir  = "/tmp/nomad"
bind_addr = "0.0.0.0"
advertise {
  http = "10.89.77.30:4646"
  rpc  = "10.89.77.30:4647"
}
client {
  enabled           = true
  servers           = ["10.89.77.20:4647"]
  cpu_total_compute = 4000
  # The internal network has no default route to find the interface by.
  network_interface = "eth0"
}
plugin "raw_exec" {
  config {
    enabled = true
  }
}
