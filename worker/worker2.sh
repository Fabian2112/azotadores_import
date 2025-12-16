#!/bin/bash

# Ruta al ejecutable del worker
BIN="./tp-2025-2c-azotadores/worker/bin/worker"

# Archivo de configuración del worker 2
CONF="worker2.config"

# ID del worker 2
ID=2

echo "Iniciando Worker con:"
echo "  - Config: $CONF"
echo "  - ID: $ID"
echo

$BIN "$CONF" "$ID"
