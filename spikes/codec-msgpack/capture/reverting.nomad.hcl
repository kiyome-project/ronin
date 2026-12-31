# A job whose next version can fail (devenv/scripts/alloc-interop.sh, run `fails`).
variable "script" {
  type = string
}
variable "reschedules" {
  type    = number
  default = 0
}

job "reverting" {
  group "g" {
    update {
      auto_revert       = true
      health_check      = "task_states"
      min_healthy_time  = "2s"
      healthy_deadline  = "20s"
      progress_deadline = "40s"
    }
    restart {
      attempts = 0
      mode     = "fail"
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
        command = "/bin/sh"
        args    = ["-c", var.script]
      }
      resources {
        cpu    = 50
        memory = 32
      }
    }
  }
}
