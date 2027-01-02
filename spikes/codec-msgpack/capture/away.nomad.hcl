# The jobs of the run `away` of devenv/scripts/alloc-interop.sh, which gives each its name.
# The task fails once on a node that has the file /tmp/fail-<job>, and removes it.
variable "type" {
  type    = string
  default = "service"
}
# Without one the job has no `disconnect` block.
variable "lost_after" {
  type    = string
  default = ""
}
variable "reconcile" {
  type    = string
  default = "best_score"
}
# `manual`: only a call says that an allocation of `g` is healthy.
variable "health" {
  type    = string
  default = "task_states"
}
# The node that it likes best.
variable "likes" {
  type    = string
  default = ""
}
# Whether it has a second group on client-2, whose health is `manual`.
variable "second" {
  type    = bool
  default = false
}

job "away" {
  type = var.type

  dynamic "group" {
    for_each = var.second ? ["g", "second"] : ["g"]
    labels   = [group.value]
    content {
      dynamic "constraint" {
        for_each = group.value == "second" ? [true] : []
        content {
          attribute = "$${node.unique.name}"
          value     = "client-2"
        }
      }
      dynamic "affinity" {
        for_each = var.likes == "" ? [] : [var.likes]
        content {
          attribute = "$${node.unique.name}"
          value     = affinity.value
          weight    = 100
        }
      }
      dynamic "update" {
        for_each = var.type == "service" ? [true] : []
        content {
          health_check      = group.value == "second" ? "manual" : var.health
          min_healthy_time  = "1s"
          healthy_deadline  = "20m"
          progress_deadline = "30m"
        }
      }
      restart {
        attempts = 0
        mode     = "fail"
      }
      dynamic "reschedule" {
        for_each = contains(["service", "batch"], var.type) ? [true] : []
        content {
          # A `batch` job has others by default, which refuse `unlimited`.
          attempts       = 0
          interval       = "0s"
          delay          = "5s"
          delay_function = "constant"
          unlimited      = true
        }
      }
      dynamic "disconnect" {
        for_each = var.lost_after == "" ? [] : [var.lost_after]
        content {
          lost_after = disconnect.value
          reconcile  = var.reconcile
        }
      }

      task "t" {
        driver = "raw_exec"
        config {
          command = "/bin/sh"
          args = ["-c", <<-SCRIPT
            trap 'exit 0' INT TERM
            while [ ! -e /tmp/fail-$${NOMAD_JOB_NAME} ]; do sleep 1; done
            rm /tmp/fail-$${NOMAD_JOB_NAME}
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
}
