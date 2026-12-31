# A job whose data moves with it (devenv/scripts/alloc-interop.sh, run `migrates`).
job "migrating" {
  group "g" {
    ephemeral_disk {
      migrate = true
      sticky  = true
    }

    task "t" {
      driver = "raw_exec"
      config {
        command = "/bin/sh"
        args    = ["-c", "echo started >>$${NOMAD_ALLOC_DIR}/data/starts; exec sleep 3600"]
      }
      resources {
        cpu    = 50
        memory = 32
      }
    }
  }
}
