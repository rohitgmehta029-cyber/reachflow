#!/bin/sh
# Publish an example event to the stage-events topic in the compose stack.
# Usage: scripts/produce.sh examples/stage_entered.json
set -eu
docker compose exec -T redpanda rpk topic produce stage-events < "$1"
