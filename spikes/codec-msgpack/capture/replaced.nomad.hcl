# The jobs of the runs `replaces`, `drains` and `returns` of devenv/scripts/alloc-interop.sh,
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

# Whether it gets a deployment.
variable "tracked" {
  type    = bool
  default = true
}
variable "max_parallel" {
  type    = number
  default = 1
}
# Its health stays unknown while a run looks.
variable "slow" {
  type    = bool
  default = false
}
# One allocation for each node.
variable "distinct" {
  type    = bool
  default = false
}

job "replaced" {
  group "g" {
    count = var.count
    dynamic "constraint" {
      for_each = var.distinct ? [true] : []
      content {
        operator = "distinct_hosts"
        value    = "true"
      }
    }
    update {
      max_parallel      = var.tracked ? 1 : 0
      min_healthy_time  = var.slow ? "10m" : "1s"
      healthy_deadline  = var.slow ? "20m" : "5m"
      progress_deadline = var.slow ? "30m" : "10m"
    }
    migrate {
      max_parallel = var.max_parallel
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
