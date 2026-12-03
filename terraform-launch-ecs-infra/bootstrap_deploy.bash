#!/usr/bin/env bash
#Allow exit code of entire pipeline to be 1 if any command exit code 1
set -euo pipefail

bash build-and-push-images-v0.bash
terraform plan -var-file="dev.tfvars" 
terraform apply -var-file="dev.tfvars" -auto-approve
bash aws-cli-run-ecs-etl-v1.bash