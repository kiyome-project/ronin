# The job of the run `away` of devenv/scripts/alloc-interop.sh with the older word for
# `disconnect`, which takes no null in a job file with variables.
job "word" {
  group "g" {
    max_client_disconnect = "1h"
    update {
      min_healthy_time = "1s"
    }
    reschedule {
      delay          = "5s"
      delay_function = "constant"
      unlimited      = true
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
