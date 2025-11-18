#include "worker.h"


int main(int argc, char* argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Uso: %s <config_path> <WORKER_ID>\n", argv[0]);
        fprintf(stderr, "Ejemplo: ./worker worker.config 1\n");
        fprintf(stderr, "Ejemplo: ./worker ../worker.config 2\n");
        return EXIT_FAILURE;
    }

    char* cfg = argv[1];
    char* id  = argv[2];

    printf("Iniciando Worker %s...\n", id);
    printf("Archivo de configuración solicitado: %s\n", cfg);
    
    // Mostrar directorio actual
    char cwd[1024];
    if (getcwd(cwd, sizeof(cwd)) != NULL) {
        printf("Directorio actual: %s\n", cwd);
    }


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
