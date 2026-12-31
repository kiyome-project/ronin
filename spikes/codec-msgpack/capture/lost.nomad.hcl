# The jobs of the run `lost` of devenv/scripts/alloc-interop.sh, which gives
# each its name; without `lost_after` it has no `disconnect` block.
variable "lost_after" {
  type    = string
  default = ""
}
variable "replace" {
  type    = bool
  default = true
}
variable "reconcile" {
  type    = string
  default = "best_score"
}
# Each group with its `min_healthy_time`.
variable "groups" {
  type    = map(string)
  default = { g = "1s" }
}

job "lost" {
  dynamic "group" {
    for_each = var.groups
    labels   = [group.key]
    content {
      update {
        min_healthy_time  = group.value
        healthy_deadline  = "20m"
        progress_deadline = "30m"
      }
      reschedule {
        delay          = "5s"
        delay_function = "constant"
        unlimited      = true
      }
      dynamic "disconnect" {
        for_each = var.lost_after == "" ? [] : [var.lost_after]
        content {
          lost_after = disconnect.value
          replace    = var.replace
          reconcile  = var.reconcile
        }
      }

      task "t" {
        driver = "raw_exec"
        config {
          command = "/bin/sleep"
          args    = ["3600"]
        }
        resources {
          cpu    = 50
          memory = 32
        }
      }
    }
  }
}
