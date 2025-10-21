#include "worker.h"
#include <stdio.h>

int main(int argc, char* argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Uso: %s <config_path> <WORKER_ID>\n", argv[0]);
        return EXIT_FAILURE;
    }

    char* cfg = argv[1];
    char* id  = argv[2];

    saludar("worker");

    // Paths para pasar al iniciar logger 
    iniciar_worker(cfg, "/home/utnso/Desktop/tp-2025-2c-azotadores/worker/worker.log", id);

    if (conectar_storage() != 0 || handshake_storage_pedir_blocksize() != 0) {
        finalizar_worker();
        return EXIT_FAILURE;
    }

    iniciar_memoria();

    if (conectar_master() != 0 || handshake_master_enviar_id() != 0) {
        finalizar_worker();
        return EXIT_FAILURE;
    }

    // Quedarse escuchando instrucciones del Master
    bucle_escuchar_master();

    finalizar_worker();
    return 0;
}
