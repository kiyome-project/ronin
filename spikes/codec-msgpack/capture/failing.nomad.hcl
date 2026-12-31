# The jobs of the runs `fails` and `cannot-fetch` of devenv/scripts/alloc-interop.sh,
# which gives each its name and the values in which it differs from the others.
variable "type" {
  type    = string
  default = "service"
}
variable "command" {
  type    = string
  default = "/bin/sh"
}
variable "args" {
  type    = list(string)
  default = ["-c", "sleep 1; exit 1"]
}
variable "restarts" {
  type    = number
  default = 0
}
variable "mode" {
  type    = string
  default = "fail"
}
variable "reschedules" {
  type    = number
  default = 0
}

job "failing" {
  type = var.type

  group "g" {
    restart {
      attempts = var.restarts
      interval = "10s"
      delay    = "1s"
      mode     = var.mode
    }
    reschedule {
      attempts       = var.reschedules
      interval       = "1h"
      delay          = "5s"
      delay_function = "constant"
      unlimited      = false
    }

    task "t" {
      driver = "raw_exec"
      config {
        command = var.command
        args    = var.args
      }
      resources {
        cpu    = 50
        memory = 32
      }
    }
  }
}
