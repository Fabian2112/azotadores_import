#include "storage.h"
#include <cliente.h>
#include <server.h>

/*
int main(int argc, char* argv[]) {
    saludar("storage");
    return 0;
}
*/

t_log* logger = NULL;
static storage_t* global_storage = NULL;

// Calcular total_blocks basado en FS_SIZE y BLOCK_SIZE
static size_t calculate_total_blocks(size_t fs_size, size_t block_size) {
    return (fs_size + block_size - 1) / block_size;
}

storage_t* inicializar_storage(const char* config_path) {

    // INICIALIZAR LOGGER PRIMERO
    logger = log_create("storage.log", "STORAGE", true, LOG_LEVEL_INFO);
    if (!logger) return NULL;

    storage_t* storage = malloc(sizeof(storage_t));
    if (!storage) {
        log_destroy(logger);
        return NULL;
    }

    storage->storage_config = config_create((char*)config_path);
    if (!storage->storage_config) {
        free(storage);
        log_destroy(logger);
        return NULL;
    }

    // Obtener configuración correcta
    char* root_path = config_get_string_value(storage->storage_config, "PUNTO_MONTAJE");
    if (!root_path) {
        config_destroy(storage->storage_config);
        free(storage);
        log_destroy(logger);
        return NULL;
    }
    
    strncpy(storage->root_path, root_path, MAX_PATH_LENGTH);
    bool fresh_start = config_get_int_value(storage->storage_config, "FRESH_START");

    // Inicializar mutex
    pthread_mutex_init(&storage->mutex, NULL);

    int result;
    if (fresh_start) {
        result = initialize_fresh_storage(storage);
    } else {
        result = load_existing_storage(storage);
    }

    if (result != 0) {
        storage_destroy(storage);
        return NULL;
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
    printf("Server iniciado, esperando conexiones...\n");

    // Mantener el proceso principal activo
    while (1) {
        sleep(1);
    }

    storage_destroy(global_storage);
    return 0;
}


int initialize_fresh_storage(storage_t* storage) {
    log_info(logger, "Inicializando storage desde cero (FRESH_START)...");
    
    // Obtener configuración del superbloque (superblock.config)
    storage->fs_size = 4096; // Valor por defecto
    storage->block_size = 128; // Valor por defecto
    
    storage->total_blocks = calculate_total_blocks(storage->fs_size, storage->block_size);
    
    // Crear directorio raíz si no existe
    struct stat st = {0};
    if (stat(storage->root_path, &st) == -1) {
        if (mkdir(storage->root_path, 0755) == -1) {
            log_error(logger, "Error al crear directorio raíz: %s", strerror(errno));
            return -1;
        }
    }

    // Verificar longitud del root_path primero
    size_t root_len = strlen(storage->root_path);
    if (root_len >= MAX_PATH_LENGTH - 50) { // Dejar margen para paths más largos
        log_error(logger, "Root path demasiado largo: %s", storage->root_path);
        return -1;
    }
    
    // Crear estructura de directorios requerida
    char path[MAX_PATH_LENGTH];
    int written;
    
    // 1. Crear superblock.config
    written = snprintf(path, MAX_PATH_LENGTH, "%s/superblock.config", storage->root_path);
    if (written < 0 || written >= MAX_PATH_LENGTH) {
        log_error(logger, "Ruta demasiado larga para superblock.config");
        return -1;
    }
    FILE* superblock = fopen(path, "w");
    if (superblock) {
        fprintf(superblock, "FS_SIZE=%zu\n", storage->fs_size);
        fprintf(superblock, "BLOCK_SIZE=%zu\n", storage->block_size);
        fclose(superblock);
    }
    
    
    // 2. Crear bitmap.bin
    written = snprintf(path, MAX_PATH_LENGTH, "%s/bitmap.bin", storage->root_path);
    if (written < 0 || written >= MAX_PATH_LENGTH) {
        log_error(logger, "Ruta demasiado larga para bitmap.bin");
        return -1;
    }
    // storage->bitmap = bitmap_create(path, storage->total_blocks);
    
    // 3. Crear blocks_hash_index.config
    written = snprintf(path, MAX_PATH_LENGTH, "%s/blocks_hash_index.config", storage->root_path);
    if (written < 0 || written >= MAX_PATH_LENGTH) {
        log_error(logger, "Ruta demasiado larga para blocks_hash_index.config");
        return -1;
    }
    FILE* hash_index = fopen(path, "w");
    if (hash_index) fclose(hash_index);
    
    // 4. Crear directorio physical_blocks
    written = snprintf(path, MAX_PATH_LENGTH, "%s/physical_blocks", storage->root_path);
    if (written < 0 || written >= MAX_PATH_LENGTH) {
        log_error(logger, "Ruta demasiado larga para physical_blocks");
        return -1;
    }
    mkdir(path, 0755);
    
    // 5. Crear directorio files
    written = snprintf(path, MAX_PATH_LENGTH, "%s/files", storage->root_path);
    if (written < 0 || written >= MAX_PATH_LENGTH) {
        log_error(logger, "Ruta demasiado larga para files");
        return -1;
    }
    mkdir(path, 0755);
    
    // 6. Crear initial_file con tag BASE
    written = snprintf(path, MAX_PATH_LENGTH, "%s/files/initial_file", storage->root_path);
    if (written < 0 || written >= MAX_PATH_LENGTH) {
        log_error(logger, "Ruta demasiado larga para initial_file");
        return -1;
    }
    mkdir(path, 0755);
    
    written = snprintf(path, MAX_PATH_LENGTH, "%s/files/initial_file/BASE", storage->root_path);
    if (written < 0 || written >= MAX_PATH_LENGTH) {
        log_error(logger, "Ruta demasiado larga para BASE");
        return -1;
    }
    mkdir(path, 0755);
    
    log_info(logger, "Storage inicializado exitosamente");
    return 0;
}


int load_existing_storage(storage_t* storage) {
    log_info(logger, "Cargando storage existente...");
    
    // Verificar que existe el directorio raíz
    struct stat st = {0};
    if (stat(storage->root_path, &st) == -1) {
        log_error(logger, "El directorio raíz no existe: %s", storage->root_path);
        return -1;
    }

    // Verificar longitud del root_path primero
    size_t root_len = strlen(storage->root_path);
    if (root_len >= MAX_PATH_LENGTH - 50) {
        log_error(logger, "Root path demasiado largo: %s", storage->root_path);
        return -1;
    }
    
    // Cargar configuración del superbloque
    char superblock_path[MAX_PATH_LENGTH];
    int written;

    written = snprintf(superblock_path, MAX_PATH_LENGTH, "%s/superblock.config", storage->root_path);
    if (written < 0 || written >= MAX_PATH_LENGTH) {
        log_error(logger, "Ruta demasiado larga para superblock.config");
        return -1;
    }
    
    t_config* superblock_config = config_create(superblock_path);
    if (superblock_config) {
        storage->fs_size = config_get_int_value(superblock_config, "FS_SIZE");
        storage->block_size = config_get_int_value(superblock_config, "BLOCK_SIZE");
        storage->total_blocks = calculate_total_blocks(storage->fs_size, storage->block_size);
        config_destroy(superblock_config);
    } else {
        log_error(logger, "No se pudo cargar superblock.config desde: %s", superblock_path);
        return -1;
    }
    
    // Cargar bitmap existente
    char bitmap_path[MAX_PATH_LENGTH];
    
    written = snprintf(bitmap_path, MAX_PATH_LENGTH, "%s/bitmap.bin", storage->root_path);
    if (written < 0 || written >= MAX_PATH_LENGTH) {
        log_error(logger, "Ruta demasiado larga para bitmap.bin");
        return -1;
    }
    // storage->bitmap = bitmap_load(bitmap_path);
    
    log_info(logger, "Storage cargado exitosamente");
    return 0;
}

void storage_destroy(storage_t* storage) {
    if (!storage) return;
    
    log_info(logger, "Destruyendo storage...");
    
    // Destruir mutex
    pthread_mutex_destroy(&storage->mutex);
    
    // Destruir configuración
    if (storage->storage_config) {
        config_destroy(storage->storage_config);
    }
    
    // Liberar estructura
    free(storage);
    
    if (logger) {
        log_destroy(logger);
    }
}