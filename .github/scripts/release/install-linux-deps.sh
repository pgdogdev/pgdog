#!/usr/bin/env bash
#
# Install Linux dependencies for the Ubuntu builder
# used for all binaries in the workspace.
#
# Ubuntu is used as the base image for all Docker images
# we distribute.
#
set -euo pipefail

# aws-lc-sys needs CMake and Clang. pg-internals also builds PostgreSQL.
# The workspace uses mold as its Linux linker.
sudo apt-get update
sudo apt-get install -y \
    build-essential cmake clang pkg-config libssl-dev mold \
    libclang-dev libicu-dev libreadline-dev zlib1g-dev bison flex perl
