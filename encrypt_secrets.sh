#!/usr/bin/env bash
# Encrypt cas-relay secrets from .env into /etc/cas-relay/credentials/*.cred
# using systemd-creds (host-key/TPM2 bound). Must be run as root on the
# target host. Re-running overwrites existing .cred files (idempotent).

set -euo pipefail

CREDS_DIR="/etc/cas-relay/credentials"
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" &> /dev/null && pwd)"

# Map: ENV_VAR_NAME -> credential file name (must match getsecret() lowercase).
SECRETS=(
    "CAS_RELAY_SECRET:cas_relay_secret"
    "CAS_RELAY_TOKEN_SECRET:cas_relay_token_secret"
)

if [[ $EUID -ne 0 ]]; then
    echo "error: must run as root (systemd-creds needs host key access)" >&2
    exit 1
fi

# Manual .env parser — values may contain <, >, &, etc.
declare -A ENV_VARS=()
load_env() {
    local file="$1" line key value
    [[ -f "$file" ]] || return 0
    while IFS= read -r line || [[ -n "$line" ]]; do
        line="${line#"${line%%[![:space:]]*}"}"
        [[ -z "$line" || "$line" == \#* ]] && continue
        [[ "$line" != *=* ]] && continue
        key="${line%%=*}"
        value="${line#*=}"
        value="${value%"${value##*[![:space:]]}"}"
        if [[ ${#value} -ge 2 ]]; then
            if [[ "${value:0:1}" == '"' && "${value: -1}" == '"' ]] \
               || [[ "${value:0:1}" == "'" && "${value: -1}" == "'" ]]; then
                value="${value:1:${#value}-2}"
            fi
        fi
        ENV_VARS["$key"]="$value"
    done < "$file"
}

load_env "${SCRIPT_DIR}/.env"

mkdir -p "$CREDS_DIR"
chmod 700 "$CREDS_DIR"

encrypted=0
empty=0
for entry in "${SECRETS[@]}"; do
    env_name="${entry%%:*}"
    cred_name="${entry##*:}"
    value="${ENV_VARS[$env_name]:-}"
    out="${CREDS_DIR}/${cred_name}.cred"
    printf '%s' "$value" | systemd-creds encrypt --name="$cred_name" - "$out"
    chmod 600 "$out"
    if [[ -z "$value" ]]; then
        echo "ok:   $env_name -> $out (empty)"
        empty=$((empty + 1))
    else
        echo "ok:   $env_name -> $out"
    fi
    encrypted=$((encrypted + 1))
done

echo
echo "encrypted: $encrypted (of which empty: $empty)"
echo "dir: $CREDS_DIR"
