// main.c
#include "worker.c"   
#include <stdio.h>

int main(int argc, char* argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Uso: %s <config_path> <WORKER_ID>\n", argv[0]);
        return EXIT_FAILURE;
    }

    const char* cfg = argv[1];
    const char* id  = argv[2];

    saludar("worker");

    // Paths para pasar al iniciar logger 
    iniciar_worker(cfg, "../src/worker.log", id);

    if (conectar_storage() != 0) {
        finalizar_worker();
        return EXIT_FAILURE;
    }
    if (handshake_storage_pedir_blocksize() != 0) {
        finalizar_worker();
        return EXIT_FAILURE;
    }

    if (conectar_master() != 0) {
        finalizar_worker();
        return EXIT_FAILURE;
    }
    if (handshake_master_enviar_id() != 0) {
        //aca se puede elegir seguir o finalizar segun protocolo
        log_warning(logger, "Handshake con Master falló");
    }

    // Quedarse escuchando instrucciones del Master
    bucle_escuchar_master();

    finalizar_worker();
    return 0;
}
