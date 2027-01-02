# The jobs of the runs `replaces` and `drains` of devenv/scripts/alloc-interop.sh,
# which gives each its name. The task takes some seconds to stop, so that a wait for its end
# shows; and it fails on a node that has the file /tmp/fail-<job>.
variable "sticky" {
  type    = bool
  default = false
}
variable "migrate" {
  type    = bool
  default = false
}
variable "count" {
  type    = number
  default = 1
}

job "replaced" {
  group "g" {
    count = var.count
    update {
      min_healthy_time = "1s"
    }
    restart {
      attempts = 0
      mode     = "fail"
    }
    reschedule {
      delay          = "5s"
      delay_function = "constant"
      unlimited      = true
    }
    ephemeral_disk {
      sticky  = var.sticky
      migrate = var.migrate
    }

    task "t" {
      driver       = "raw_exec"
      kill_timeout = "20s"
      config {
        command = "/bin/sh"
        args = ["-c", <<-SCRIPT
          trap 'sleep 3; exit 0' INT TERM
          echo started >>$${NOMAD_ALLOC_DIR}/data/starts
          while [ ! -e /tmp/fail-$${NOMAD_JOB_NAME} ]; do sleep 1; done
          exit 1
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
