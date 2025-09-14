#include "storage.h"
#include <cliente.h>
#include <server.h>

/*
int main(int argc, char* argv[]) {
    saludar("storage");
    return 0;
}
*/

static storage_t* global_storage = NULL;

int main(int argc, char* argv[]) {
    if (argc != 2) {
        fprintf(stderr, "Usage: %s <config_path>\n", argv[0]);
        return 1;
    }

    // Configurar manejo de señales
    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);

    // Inicializar storage
    global_storage = storage_init(argv[1]);
    if (!global_storage) {
        fprintf(stderr, "Fallo para inicializar storage\n");
        return 1;
    }

    printf("Storage INICIALIZADO\n");
    printf("Root path: %s\n", global_storage->root_path);
    printf("Block size: %zu bytes\n", global_storage->block_size);
    printf("Total blocks: %zu\n", global_storage->total_blocks);

    // Iniciar servidor multihilo
    if (start_server(global_storage) != 0) {
        fprintf(stderr, "Falló para iniciar server\n");
        storage_destroy(global_storage);
        return 1;
    }

    printf("Server iniciado, esperando conexiones...\n");

    // Mantener el proceso principal activo
    while (1) {
        sleep(1);
    }

    storage_destroy(global_storage);
    return 0;
}