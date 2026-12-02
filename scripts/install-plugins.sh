#!/bin/sh
# Compatibility entry point for existing deployment scripts.
exec sh "$(dirname "$0")/install-custom-nodes.sh" "$@"
