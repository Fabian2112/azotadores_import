#!/bin/bash

# Ruta al ejecutable del worker
BIN="./tp-2025-2c-azotadores/worker/bin/worker"

# Archivo de configuración
CONF="worker1.config"

# ID del worker
ID=1

echo "Iniciando Worker con:"
echo "  - Config: $CONF"
echo "  - ID: $ID"
echo

$BIN "$CONF" "$ID"
