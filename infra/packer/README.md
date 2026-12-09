# Circulex Sandbox Golden AMI

Builds the Ubuntu 24.04 LTS AMI used by `circulex-backend` when provisioning isolated EC2 sandboxes for regulatory circular workflows.

## Prerequisites
- HashiCorp Packer (`>= 1.9`)
- AWS credentials with EC2 AMI creation permissions

## Build
```bash
packer init infra/packer/sandbox.pkr.hcl
packer build -var "aws_region=ap-south-1" infra/packer/sandbox.pkr.hcl
```

Update your EC2 Launch Template (or `EC2_SANDBOX_AMI_ID` / `EC2_LAUNCH_TEMPLATE_ID`) with the resulting AMI ID from `packer-manifest.json`.
