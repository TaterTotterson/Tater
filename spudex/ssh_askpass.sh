#!/bin/sh
# OpenSSH invokes this directly. Only answer password prompts.
case "${SSH_ASKPASS_PROMPT-}" in
    confirm) exit 1 ;;
esac
case "${1-}" in
    *assword:*) printf '%s\n' "$TATER_TERMINAL_SSH_PASSWORD" ;;
    *) exit 1 ;;
esac
