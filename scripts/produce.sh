#!/bin/sh
# Publish an example event to the task-events topic in the compose stack.
# Usage: scripts/produce.sh examples/task_assigned.json
set -eu
docker compose exec -T redpanda rpk topic produce task-events < "$1"
