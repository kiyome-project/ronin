# The `system` and `sysbatch` jobs of the run `systems` of devenv/scripts/alloc-interop.sh,
# which gives each its name. The task takes `stops` seconds to stop, so that a wait for its end
# shows, and it ends by itself on a node that has the file /tmp/end-<job>.
variable "type" {
  type = string
}
variable "stops" {
  type    = number
  default = 0
}

job "system" {
  type = var.type

  group "g" {
    task "t" {
      driver       = "raw_exec"
      kill_timeout = "30s"
      config {
        command = "/bin/sh"
        args = ["-c", <<-SCRIPT
          trap 'sleep ${var.stops}; exit 0' INT TERM
          while [ ! -e /tmp/end-$${NOMAD_JOB_NAME} ]; do sleep 1; done
        SCRIPT
        ]
      }
      resources {
        cpu    = 50
        memory = 32
      }
    }
  }
}
