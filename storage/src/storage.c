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


storage_t* inicializar_storage(const char* config_path) {
    storage_t* storage = malloc(sizeof(storage_t));
    if (!storage) return NULL;

    storage->storage_config = config_create(config_path);
    if (!storage->storage_config) {
        free(storage);
        return NULL;
    }

    // Obtener configuración
    strncpy(storage->root_path, config_get_string_value(storage->storage_config, "ROOT_PATH"), MAX_PATH_LENGTH);
    bool fresh_start = config_get_bool_value(storage->storage_config, "FRESH_START");

    // Inicializar mutex
    pthread_mutex_init(&storage->mutex, NULL);

    if (fresh_start) {
        if (initialize_fresh_storage(storage) != 0) {
            storage_destroy(storage);
            return NULL;
        }
    } else {
        if (load_existing_storage(storage) != 0) {
            storage_destroy(storage);
            return NULL;
        }
    }

    return storage;
}


int main(int argc, char* argv[]) {
    if (argc != 2) {
        fprintf(stderr, "Usage: %s <config_path>\n", argv[0]);
        return 1;
    }

    // Inicializar storage
    global_storage = inicializar_storage(argv[1]);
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