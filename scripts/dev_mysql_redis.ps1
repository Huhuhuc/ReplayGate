# Run only the datastores locally for `go run ./cmd/replaygate all`.
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
docker compose up -d mysql redis
docker compose ps mysql redis
