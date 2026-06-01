#!/bin/bash
export DAGSTER_HOME="$(pwd)/.dagster_home"
source venv/bin/activate
dagster dev -w workspace.yaml
