# The jobs of the run `again` of devenv/scripts/alloc-interop.sh, which gives each its name.
# The tasks of version `v` fail, each after `lasts` seconds, as often as the file
# /tmp/fail-<job>-<v> of the node says.
variable "type" {
  type    = string
  default = "service"
}
variable "v" {
  type    = number
  default = 0
}
variable "lasts" {
  type    = number
  default = 0
}
variable "cpu" {
  type    = number
  default = 50
}
# Whether it gets a deployment.
variable "tracked" {
  type    = bool
  default = false
}
variable "canary" {
  type    = number
  default = 0
}
# 0 is without a limit; less than that, none.
variable "attempts" {
  type    = number
  default = 0
}
variable "interval" {
  type    = string
  default = "1h"
}
variable "delay" {
  type    = string
  default = "5s"
}
variable "function" {
  type    = string
  default = "constant"
}
variable "max_delay" {
  type    = string
  default = "1h"
}

job "again" {
  type = var.type

  group "g" {
    dynamic "update" {
      for_each = var.type == "service" ? [true] : []
      content {
        max_parallel      = var.tracked ? 1 : 0
        canary            = var.canary
        min_healthy_time  = "1s"
        healthy_deadline  = "20m"
        progress_deadline = "30m"
      }
    }
    restart {
      attempts = 0
      mode     = "fail"
    }
    reschedule {
      attempts       = max(var.attempts, 0)
      interval       = var.attempts > 0 ? var.interval : "0s"
      delay          = var.delay
      delay_function = var.function
      max_delay      = var.max_delay
      unlimited      = var.attempts == 0
    }

    task "t" {
      driver = "raw_exec"
      config {
        command = "/bin/sh"
        args = ["-c", <<-SCRIPT
          trap 'exit 0' INT TERM
          left=/tmp/fail-$${NOMAD_JOB_NAME}-${var.v}
          until [ -s $left ] && [ "$(cat $left)" -gt 0 ]; do sleep 1; done
          echo $(($(cat $left) - 1)) >$left
          sleep ${var.lasts}
          exit 1
        SCRIPT
        ]
      }
      resources {
        cpu    = var.cpu
        memory = 32
      }
    }
  }
}
