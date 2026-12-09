packer {
  required_plugins {
    amazon = {
      version = ">= 1.2.8"
      source  = "github.com/hashicorp/amazon"
    }
  }
}

variable "aws_region" {
  type    = string
  default = "ap-south-2"
}

variable "builder_instance_type" {
  type        = string
  default     = "t3.medium"
  description = "Instance type used ONLY by Packer's temporary builder VM (not locked into the AMI)."
}

variable "ami_name_prefix" {
  type    = string
  default = "circulex-sandbox"
}

variable "runtime_repo_url" {
  type        = string
  default     = ""
  description = "Optional circulex-agent-runtime Git URL to pre-clone and uv sync into the AMI for warm startup."
}

variable "deploy_key_b64" {
  type        = string
  default     = ""
  sensitive   = true
  description = "Optional base64-encoded read-only SSH private key used ONLY during Packer build to clone private runtime_repo_url (deleted before snapshot)."
}

source "amazon-ebs" "sandbox" {
  ami_name      = "${var.ami_name_prefix}-{{timestamp}}"
  instance_type = var.builder_instance_type
  region        = var.aws_region

  source_ami_filter {
    filters = {
      name                = "ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"
      root-device-type    = "ebs"
      virtualization-type = "hvm"
    }
    most_recent = true
    owners      = ["099720109947", "099720109477"] # Canonical (standard & opt-in regions)
  }

  launch_block_device_mappings {
    device_name           = "/dev/sda1"
    volume_size           = 30
    volume_type           = "gp3"
    delete_on_termination = true
  }

  ssh_username = "ubuntu"

  tags = {
    Name      = "${var.ami_name_prefix}"
    ManagedBy = "packer"
    Project   = "circulex"
  }
}

build {
  name    = "circulex-sandbox"
  sources = ["source.amazon-ebs.sandbox"]

  provisioner "shell" {
    execute_command = "chmod +x {{ .Path }}; {{ .Vars }} /bin/bash {{ .Path }}"
    environment_vars = [
      "RUNTIME_REPO_URL=${var.runtime_repo_url}",
      "DEPLOY_KEY_B64=${var.deploy_key_b64}",
    ]
    inline = [
      "set -euo pipefail",
      "sudo apt-get update -y",
      "sudo apt-get install -y git curl jq ca-certificates build-essential unzip",

      # AWS CLI v2
      "curl -fsSL 'https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip' -o /tmp/awscliv2.zip",
      "unzip -q /tmp/awscliv2.zip -d /tmp",
      "sudo /tmp/aws/install",
      "rm -rf /tmp/aws /tmp/awscliv2.zip",

      # uv (manages Python 3.12+ and per-repo virtualenvs)
      "curl -LsSf https://astral.sh/uv/install.sh | sh",
      "echo 'export PATH=\"$HOME/.local/bin:$PATH\"' >> ~/.bashrc",

      # mise (per-repo language toolchains: Node, Go, Java, Python, etc.)
      "curl -fsSL https://mise.run | sh",

      # strands-agents/box (OS-level sandbox + Dogwood policy + credential injection)
      "curl -fsSL https://raw.githubusercontent.com/strands-agents/box/main/install.sh | sh",

      # Goose CLI coding agent (skip interactive tty configure during AMI build)
      "curl -fsSL https://github.com/block/goose/releases/latest/download/download_cli.sh | CONFIGURE=false bash",

      # Pre-install Python 3.12 via uv and create workspace directories
      "$HOME/.local/bin/uv python install 3.12",
      "sudo mkdir -p /opt/circulex/circulex-agent-runtime /opt/circulex/workspace",
      "sudo chown -R ubuntu:ubuntu /opt/circulex",

      # Warm up circulex-agent-runtime dependencies if repo URL is provided (then wipe build key)
      "mkdir -p /home/ubuntu/.ssh && chmod 700 /home/ubuntu/.ssh",
      "ssh-keyscan -H github.com >> /home/ubuntu/.ssh/known_hosts 2>/dev/null || true",
      "if [ -n \"$RUNTIME_REPO_URL\" ] && [ -n \"$DEPLOY_KEY_B64\" ]; then echo \"$DEPLOY_KEY_B64\" | base64 -d > /tmp/circulex_deploy_key && chmod 600 /tmp/circulex_deploy_key && GIT_SSH_COMMAND='ssh -i /tmp/circulex_deploy_key -o IdentitiesOnly=yes' git clone \"$RUNTIME_REPO_URL\" /opt/circulex/circulex-agent-runtime && cd /opt/circulex/circulex-agent-runtime && ($HOME/.local/bin/uv sync --frozen || $HOME/.local/bin/uv sync); fi",
      "rm -f /tmp/circulex_deploy_key"
    ]
  }

  post-processor "manifest" {
    output     = "packer-manifest.json"
    strip_path = true
  }
}
