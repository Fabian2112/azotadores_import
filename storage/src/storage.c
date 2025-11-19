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
t_list* lista_workers_storage = NULL;
pthread_mutex_t mutex_workers_storage;
int contador_worker_id_storage = 0;

// Calcular total_blocks basado en FS_SIZE y BLOCK_SIZE
static size_t calculate_total_blocks(size_t fs_size, size_t block_size) {
    if (block_size == 0) {
        log_error(logger, "Error: BLOCK_SIZE no puede ser 0");
        return 0;
    }
    
    // Calcular total de bloques con redondeo hacia arriba
    size_t total_blocks = (fs_size + block_size - 1) / block_size;
    
    log_info(logger, "Calculando total de bloques: FS_SIZE=%zu, BLOCK_SIZE=%zu -> TOTAL_BLOCKS=%zu", 
             fs_size, block_size, total_blocks);
    
    return total_blocks;
}

storage_t* inicializar_storage(const char* config_path) {

    // Primero buscar el archivo de configuración en ubicaciones relativas
    char* ubicaciones[] = {
        (char*)config_path,           // Ruta original
        "../storage.config",          // Un nivel arriba (desde bin/)
        "../../storage/storage.config", // Desde raíz del proyecto  
        "./storage.config",           // Directorio actual
        "storage.config",             // Solo el nombre
        NULL
    };
    
    FILE* archivo_encontrado = NULL;
    char* ruta_final = NULL;
    
    for (int i = 0; ubicaciones[i] != NULL; i++) {
        archivo_encontrado = fopen(ubicaciones[i], "r");
        if (archivo_encontrado != NULL) {
            ruta_final = ubicaciones[i];
            printf("Archivo de configuración encontrado en: %s\n", ruta_final);
            fclose(archivo_encontrado);
            break;
        }
    }
    
    if (ruta_final == NULL) {
        fprintf(stderr, "Error: No se pudo encontrar storage.config en ninguna ubicación\n");
        return NULL;
    }

    logger = log_create("storage.log", "STORAGE", true, LOG_LEVEL_INFO);
    if (!logger) {
        fprintf(stderr, "Error al crear logger\n");
        return NULL;
    }

    log_info(logger, "Inicializando storage con configuración: %s", ruta_final);

    storage_t* storage = malloc(sizeof(storage_t));
    if (!storage) {
        log_error(logger, "Error al allocar storage");
        log_destroy(logger);
        return NULL;
    }

    // Inicializar estructura con valores por defecto
    memset(storage, 0, sizeof(storage_t));

    storage->storage_config = config_create(ruta_final);
    if (!storage->storage_config) {
        log_error(logger, "Error al cargar configuración desde: %s", ruta_final);
        free(storage);
        log_destroy(logger);
        return NULL;
    }

    // DEBUG: Mostrar todas las propiedades cargadas
    log_info(logger, "=== DEBUG: Propiedades cargadas ===");

    // Obtener configuración con validación
    char* propiedades[] = {
        "PUNTO_MONTAJE", "FRESH_START", "RETARDO_OPERACION", 
        "RETARDO_ACCESO_BLOQUE", "LOG_LEVEL"
    };
    
    for (int i = 0; i < 5; i++) {
        if (config_has_property(storage->storage_config, propiedades[i])) {
            char* valor = config_get_string_value(storage->storage_config, propiedades[i]);
            log_info(logger, "  %s = %s", propiedades[i], valor ? valor : "NULL");
        } else {
            log_error(logger, "  %s = NO ENCONTRADO", propiedades[i]);
        }
    }
    log_info(logger, "=== FIN DEBUG ===");

    // Obtener configuración correcta
    char* root_path = config_get_string_value(storage->storage_config, "PUNTO_MONTAJE");
    if (!root_path) {
        log_error(logger, "PUNTO_MONTAJE no encontrado en configuración");
        config_destroy(storage->storage_config);
        free(storage);
        log_destroy(logger);
        return NULL;
    }
    
    strncpy(storage->root_path, root_path, MAX_PATH_LENGTH);
    storage->root_path[MAX_PATH_LENGTH - 1] = '\0'; // Asegurar terminación
    
    // Obtener FRESH_START de forma confiable
    bool fresh_start = false;

    if (config_has_property(storage->storage_config, "FRESH_START")) {
        char* fresh_start_str = config_get_string_value(storage->storage_config, "FRESH_START");
        log_info(logger, "FRESH_START string: '%s'", fresh_start_str);
        
        // Usar solo la comparación de string, NO config_get_int_value
        if (fresh_start_str && strcasecmp(fresh_start_str, "TRUE") == 0) {
            fresh_start = true;
            log_info(logger, "FRESH_START interpretado como: TRUE");
        } else {
            fresh_start = false;
            log_info(logger, "FRESH_START interpretado como: FALSE");
        }
    } else {
        log_error(logger, "FRESH_START no encontrado en configuración");
        config_destroy(storage->storage_config);
        free(storage);
        log_destroy(logger);
        return NULL;
    }

    log_info(logger, "Configuración cargada - PUNTO_MONTAJE: %s, FRESH_START: %s", 
             storage->root_path, fresh_start ? "TRUE" : "FALSE");



    // Inicializar mutex
    if (pthread_mutex_init(&storage->mutex, NULL) != 0) {
        log_error(logger, "Error al inicializar mutex");
        config_destroy(storage->storage_config);
        free(storage);
        log_destroy(logger);
        return NULL;
    }

    int result;
    if (fresh_start) {
        log_info(logger, "Iniciando storage FRESH_START");
        result = initialize_fresh_storage(storage);
    } else {
        log_info(logger, "Cargando storage existente");
        result = load_existing_storage(storage);
    }

    if (result != 0) {
        log_error(logger, "Error al inicializar/cargar storage: %d", result);
        storage_destroy(storage);
        return NULL;
    }

    log_info(logger, "Storage inicializado exitosamente");
    return storage;
}


int main(int argc, char* argv[]) {
    if (argc != 2) {
        fprintf(stderr, "Usage: %s <config_path>\n", argv[0]);
        fprintf(stderr, "Ejemplo: ./storage storage.config\n");
        fprintf(stderr, "Ejemplo: ./storage ../storage.config\n");
        return 1;
    }

    printf("Iniciando Storage...\n");
    printf("Archivo de configuración solicitado: %s\n", argv[1]);
    
    // Mostrar directorio actual
    char cwd[1024];
    if (getcwd(cwd, sizeof(cwd)) != NULL) {
        printf("Directorio actual: %s\n", cwd);
    }

    // Inicializar lista de workers para storage
    lista_workers_storage = list_create();
    pthread_mutex_init(&mutex_workers_storage, NULL);

    // Inicializar storage
    global_storage = inicializar_storage(argv[1]);
    if (!global_storage) {
        fprintf(stderr, "Fallo para inicializar storage\n");
        list_destroy(lista_workers_storage);
        pthread_mutex_destroy(&mutex_workers_storage);
        return 1;
    }

    printf("Storage INICIALIZADO\n");
    printf("Root path: %s\n", global_storage->root_path);
    
    // Iniciar servidor con mensaje específico
    log_info(logger, "=== Servidor Storage iniciado ===");
    log_info(logger, "Esperando conexiones de Workers...");
    printf("Server iniciado, esperando conexiones de Workers...\n");

    // Iniciar servidor
    iniciar_servidor_storage();

    // Mantener el proceso principal activo
    while (1) {
        sleep(1);
    }

    // Limpiar recursos
    list_destroy_and_destroy_elements(lista_workers_storage, free);
    pthread_mutex_destroy(&mutex_workers_storage);
    storage_destroy(global_storage);
    return 0;
}


void iniciar_servidor_storage() {
    // Obtener puerto de escucha desde configuración
    int puerto_escucha = config_get_int_value(global_storage->storage_config, "PUERTO_ESCUCHA");
    
    int socket_servidor = iniciar_servidor(logger, puerto_escucha);
    
    if (socket_servidor == -1) {
        log_error(logger, "Error al iniciar el servidor Storage");
        return;
    }
    
    log_info(logger, "Servidor Storage iniciado en puerto %d", puerto_escucha);
    log_info(logger, "Esperando conexiones de Workers...");
    
    while (1) {
        int socket_cliente = esperar_cliente(logger, socket_servidor);
        
        if (socket_cliente == -1) {
            log_error(logger, "Error al aceptar cliente");
            continue;
        }
        
        // Recibir handshake para identificar tipo de módulo
        int cod_op_network;
        ssize_t bytes = recv(socket_cliente, &cod_op_network, sizeof(int), MSG_WAITALL);
        
        if (bytes <= 0) {
            log_warning(logger, "Cliente se desconectó antes del handshake");
            close(socket_cliente);
            continue;
        }
        
        // Convertir de network byte order
        int cod_op = ntohl(cod_op_network);
        log_info(logger, "Handshake recibido - Código OP: %d (network: %d)", cod_op, cod_op_network);

        // Solo aceptar Workers (con GET_BLOCK_SIZE o WORKER)
        if (cod_op == WORKER || cod_op == GET_BLOCK_SIZE) {
            // Obtener información del cliente
            struct sockaddr_in cliente_addr;
            socklen_t addr_len = sizeof(cliente_addr);
            char cliente_ip[INET_ADDRSTRLEN];
            
            if (getpeername(socket_cliente, (struct sockaddr*)&cliente_addr, &addr_len) == 0) {
                inet_ntop(AF_INET, &cliente_addr.sin_addr, cliente_ip, INET_ADDRSTRLEN);
            } else {
                strcpy(cliente_ip, "IP desconocida");
            }
            
            log_info(logger, "## Se conecta un Worker desde %s - Socket: %d", 
                     cliente_ip, socket_cliente);
            
            // Crear y agregar worker
            pthread_mutex_lock(&mutex_workers_storage);
            
            t_worker_storage* worker = malloc(sizeof(t_worker_storage));
            worker->worker_id = contador_worker_id_storage++;
            worker->socket_worker = socket_cliente;
            worker->conectado = true;
            
            list_add(lista_workers_storage, worker);
            int cantidad_workers = list_size(lista_workers_storage);
            
            pthread_mutex_unlock(&mutex_workers_storage);
            
            log_info(logger, "## Worker conectado | Worker ID: %d | Total Workers: %d", worker->worker_id, cantidad_workers);

            // Si el Worker envió GET_BLOCK_SIZE, responder inmediatamente
            if (cod_op == GET_BLOCK_SIZE) {
                log_info(logger, "Respondiendo GET_BLOCK_SIZE inmediatamente al Worker %d", worker->worker_id);
                
                // Enviar BLOCK_SIZE con endianness correcto
                int codigo_respuesta = BLOCK_SIZE;
                int codigo_network = htonl(codigo_respuesta);
                size_t block_size = 4096;
                uint32_t block_size_network = htonl((uint32_t)block_size);
                
                send(socket_cliente, &codigo_network, sizeof(int), MSG_NOSIGNAL);
                send(socket_cliente, &block_size_network, sizeof(uint32_t), MSG_NOSIGNAL);
                
                log_info(logger, "BLOCK_SIZE enviado al Worker %d", worker->worker_id);
            }
                   
            // Crear hilo para atender al worker
            pthread_t hilo_worker;
            pthread_create(&hilo_worker, NULL, atender_worker_storage, worker);
            pthread_detach(hilo_worker);
        } else {
            log_warning(logger, "Tipo de módulo no reconocido (%d) - Cerrando conexión", cod_op);
            close(socket_cliente);
        }
    }
    
    close(socket_servidor);
}


void* atender_worker_storage(void* args) {
    t_worker_storage* worker = (t_worker_storage*)args;
    
    log_info(logger, "Iniciando atención al Worker %d", worker->worker_id);
    
    //Procesar mensajes del worker
    bool conexion_activa = true;
    
    while (conexion_activa && worker->conectado) {
        // Verificar si la conexión sigue activa
        int cod_op_network;
        ssize_t bytes = recv(worker->socket_worker, &cod_op_network, sizeof(int), MSG_WAITALL);
        
        if (bytes <= 0) {
            conexion_activa = false;
            break;
        }

        int cod_op = ntohl(cod_op_network);
        log_info(logger, "Worker %d envió código OP: %d", worker->worker_id, cod_op);

        switch (cod_op) {
            case GET_BLOCK_SIZE: {
                log_info(logger, "Worker %d solicitó BLOCK_SIZE", worker->worker_id);
                
                // Enviar respuesta con endianness correcto
                int codigo_respuesta = BLOCK_SIZE;
                int codigo_network = htonl(codigo_respuesta);
                
                size_t block_size = 4096; // O obtener de configuración
                uint32_t block_size_network = htonl((uint32_t)block_size);
                
                log_info(logger, "Enviando BLOCK_SIZE=%zu (código OP: %d)", block_size, codigo_respuesta);
                
                // Enviar código de operación
                ssize_t sent1 = send(worker->socket_worker, &codigo_network, sizeof(uint32_t), MSG_NOSIGNAL);
                // Enviar tamaño del bloque
                ssize_t sent2 = send(worker->socket_worker, &block_size_network, sizeof(uint32_t), MSG_NOSIGNAL);
                
                if (sent1 <= 0 || sent2 <= 0) {
                    log_error(logger, "Error al enviar BLOCK_SIZE al Worker %d", worker->worker_id);
                    conexion_activa = false;
                } else {
                    log_info(logger, "BLOCK_SIZE enviado exitosamente al Worker %d", worker->worker_id);
                }
                break;
            }

            case OP_CREATE: {
                log_info(logger, "Worker %d solicitó OP_CREATE", worker->worker_id);
                manejar_create_file(worker->socket_worker);
                break;
            }
            
            case OP_WRITE: {
                log_info(logger, "Worker %d solicitó OP_WRITE", worker->worker_id);
                manejar_write_page(worker->socket_worker);
                break;
            }
            
            case OP_READ: {
                log_info(logger, "Worker %d solicitó OP_READ", worker->worker_id);
                manejar_read_page(worker->socket_worker);
                break;
            }
            
            case OP_TRUNCATE: {
                log_info(logger, "Worker %d solicitó OP_TRUNCATE", worker->worker_id);
                manejar_truncate_file(worker->socket_worker);
                break;
            }
            
            case OP_DELETE: {
                log_info(logger, "Worker %d solicitó OP_DELETE", worker->worker_id);
                manejar_delete_file(worker->socket_worker);
                break;
            }
            
            case OP_TAG: {
                log_info(logger, "Worker %d solicitó TAG", worker->worker_id);
                manejar_tag_file(worker->socket_worker);
                break;
            }
            
            case OP_COMMIT: {
                log_info(logger, "Worker %d solicitó COMMIT", worker->worker_id);
                manejar_commit_file(worker->socket_worker);
                break;
            }

            case OP_FLUSH: {
                log_info(logger, "Worker %d solicitó FLUSH", worker->worker_id);
                manejar_flush_file(worker->socket_worker);
                break;
            }

            default:
                log_warning(logger, "Código de operación desconocido del Worker %d: %d", 
                           worker->worker_id, cod_op);
                break;
        }
    }
    
    // Worker desconectado
    pthread_mutex_lock(&mutex_workers_storage);
    worker->conectado = false;
    list_remove_element(lista_workers_storage, worker);
    int cantidad_workers = list_size(lista_workers_storage);
    pthread_mutex_unlock(&mutex_workers_storage);
    
    log_info(logger, "## Worker desconectado | Worker ID: %d | Workers restantes: %d",
             worker->worker_id, cantidad_workers);
    
    close(worker->socket_worker);
    free(worker);
    
    return NULL;
}

// Función auxiliar para eliminar directorios recursivamente (fallback)
static int remove_directory_recursive(const char* path) {
    DIR* dir = opendir(path);
    if (!dir) {
        log_error(logger, "No se pudo abrir directorio: %s", path);
        return -1;
    }
    
    struct dirent* entry;
    int result = 0;
    
    while ((entry = readdir(dir)) != NULL) {
        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) {
            continue;
        }
        
        char full_path[MAX_PATH_LENGTH * 2];
        int written = snprintf(full_path, sizeof(full_path), "%s/%s", path, entry->d_name);
        
        if (written < 0 || written >= (int)sizeof(full_path)) {
            log_error(logger, "Path demasiado largo: %s/%s", path, entry->d_name);
            result = -1;
            continue;
        }
        
        struct stat statbuf;
        if (stat(full_path, &statbuf) == -1) {
            log_error(logger, "No se pudo obtener stat de: %s", full_path);
            result = -1;
            continue;
        }
        
        if (S_ISDIR(statbuf.st_mode)) {
            // Es un directorio, eliminar recursivamente
            if (remove_directory_recursive(full_path) != 0) {
                result = -1;
            }
        } else {
            // Es un archivo, eliminar directamente
            if (unlink(full_path) == -1) {
                log_error(logger, "No se pudo eliminar archivo: %s - %s", full_path, strerror(errno));
                result = -1;
            }
        }
    }
    
    closedir(dir);
    
    // Eliminar el directorio vacío
    if (rmdir(path) == -1) {
        log_error(logger, "No se pudo eliminar directorio: %s - %s", path, strerror(errno));
        result = -1;
    }
    
    return result;
}


int initialize_fresh_storage(storage_t* storage) {
    log_info(logger, "Inicializando storage desde cero (FRESH_START)...");
       
    storage->total_blocks = calculate_total_blocks(storage->fs_size, storage->block_size);


    // LIMPIAR VOLUMEN EXISTENTE (FRESH_START)
    log_info(logger, "FRESH_START: Limpiando volumen existente...");

    int written;

    // 1. Eliminar directorio files y todo su contenido
    char files_path[MAX_PATH_LENGTH * 2];
    snprintf(files_path, sizeof(files_path), "%s/%s", storage->root_path, FILES_DIR);
    
    if (access(files_path, F_OK) == 0) {
        log_info(logger, "FRESH_START: Eliminando directorio files: %s", files_path);
        char command[MAX_PATH_LENGTH * 2 + 20]; 
        int cmd_written = snprintf(command, sizeof(command), "rm -rf \"%s\"", files_path);
        
        if (cmd_written < 0 || cmd_written >= (int)sizeof(command)) {
            log_error(logger, "FRESH_START: Comando demasiado largo para eliminar files");
            // Fallback: usar función recursiva manual
            if (remove_directory_recursive(files_path) != 0) {
                log_warning(logger, "FRESH_START: No se pudo eliminar directorio files completamente");
            }
        } else {
            int result = system(command);
            if (result != 0) {
                log_warning(logger, "FRESH_START: No se pudo eliminar directorio files completamente");
            }
        }
    }
    
    // 2. Eliminar directorio physical_blocks y todo su contenido
    char physical_blocks_path[MAX_PATH_LENGTH * 2];
    written = snprintf(physical_blocks_path, sizeof(physical_blocks_path), "%s/%s", storage->root_path, PHYSICAL_BLOCKS_DIR);
    
    if (written < 0 || written >= (int)sizeof(physical_blocks_path)) {
        log_error(logger, "FRESH_START: Path demasiado largo para physical_blocks");
        return -1;
    }
    
    if (access(physical_blocks_path, F_OK) == 0) {
        log_info(logger, "FRESH_START: Eliminando directorio physical_blocks: %s", physical_blocks_path);
        
        char command[MAX_PATH_LENGTH * 2 + 20];
        int cmd_written = snprintf(command, sizeof(command), "rm -rf \"%s\"", physical_blocks_path);
        
        if (cmd_written < 0 || cmd_written >= (int)sizeof(command)) {
            log_error(logger, "FRESH_START: Comando demasiado largo para eliminar physical_blocks");
            // Fallback: usar función recursiva manual
            if (remove_directory_recursive(physical_blocks_path) != 0) {
                log_warning(logger, "FRESH_START: No se pudo eliminar directorio physical_blocks completamente");
            }
        } else {
            int result = system(command);
            if (result != 0) {
                log_warning(logger, "FRESH_START: No se pudo eliminar directorio physical_blocks completamente");
            }
        }
    }
    
    // 3. Eliminar archivo blocks_hash_index.config
    char hash_index_path[MAX_PATH_LENGTH * 2];
    written = snprintf(hash_index_path, sizeof(hash_index_path), "%s/blocks_hash_index.config", storage->root_path);
    
    if (written < 0 || written >= (int)sizeof(hash_index_path)) {
        log_error(logger, "FRESH_START: Path demasiado largo para blocks_hash_index.config");
        return -1;
    }
    
    if (access(hash_index_path, F_OK) == 0) {
        log_info(logger, "FRESH_START: Eliminando blocks_hash_index.config: %s", hash_index_path);
        if (unlink(hash_index_path) == -1) {
            log_warning(logger, "FRESH_START: No se pudo eliminar blocks_hash_index.config: %s", strerror(errno));
        }
    }
    
    // 4. Eliminar archivo bitmap.bin
    char bitmap_path[MAX_PATH_LENGTH * 2];
    written = snprintf(bitmap_path, sizeof(bitmap_path), "%s/bitmap.bin", storage->root_path);
    
    if (written < 0 || written >= (int)sizeof(bitmap_path)) {
        log_error(logger, "FRESH_START: Path demasiado largo para bitmap.bin");
        return -1;
    }
    
    if (access(bitmap_path, F_OK) == 0) {
        log_info(logger, "FRESH_START: Eliminando bitmap.bin: %s", bitmap_path);
        if (unlink(bitmap_path) == -1) {
            log_warning(logger, "FRESH_START: No se pudo eliminar bitmap.bin: %s", strerror(errno));
        }
    }
    
    // Verificar que se pueden crear los directorios
    char test_dir[MAX_PATH_LENGTH * 2];
    snprintf(test_dir, sizeof(test_dir), "%s/%s", storage->root_path, FILES_DIR);
    
    log_info(logger, "Creando directorio files: %s", test_dir);
    if (mkdir(test_dir, 0755) == -1 && errno != EEXIST) {
        log_error(logger, "Error al crear directorio files: %s", strerror(errno));
        return -1;
    }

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
    
    // 1. Crear bitmap.bin
    written = snprintf(path, MAX_PATH_LENGTH, "%s/bitmap.bin", storage->root_path);
    if (written < 0 || written >= MAX_PATH_LENGTH) {
        log_error(logger, "Ruta demasiado larga para bitmap.bin");
        return -1;
    }
    // storage->bitmap = bitmap_create(path, storage->total_blocks);
    
    // 2. Crear blocks_hash_index.config
    written = snprintf(path, MAX_PATH_LENGTH, "%s/blocks_hash_index.config", storage->root_path);
    if (written < 0 || written >= MAX_PATH_LENGTH) {
        log_error(logger, "Ruta demasiado larga para blocks_hash_index.config");
        return -1;
    }
    FILE* hash_index = fopen(path, "w");
    if (hash_index) fclose(hash_index);
    
    // 3. Crear directorio physical_blocks
    written = snprintf(path, MAX_PATH_LENGTH, "%s/physical_blocks", storage->root_path);
    if (written < 0 || written >= MAX_PATH_LENGTH) {
        log_error(logger, "Ruta demasiado larga para physical_blocks");
        return -1;
    }
    mkdir(path, 0755);
    
    // 4. Crear directorio files
    written = snprintf(path, MAX_PATH_LENGTH, "%s/files", storage->root_path);
    if (written < 0 || written >= MAX_PATH_LENGTH) {
        log_error(logger, "Ruta demasiado larga para files");
        return -1;
    }
    mkdir(path, 0755);
    
    // 5. Crear initial_file con tag BASE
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

// Función auxiliar para recibir strings del Worker
char* recibir_string_del_worker(int socket) {
    // Primero recibir el tamaño
    uint32_t size_network;
    if (recv(socket, &size_network, sizeof(uint32_t), MSG_WAITALL) <= 0) {
        return NULL;
    }
    uint32_t size = ntohl(size_network);
    
    // Recibir el string
    char* str = malloc(size);
    if (recv(socket, str, size, MSG_WAITALL) <= 0) {
        free(str);
        return NULL;
    }
    
    return str;
}

// Función auxiliar NUEVA - recibe string SIN esperar tamaño previo
char* recibir_string_directo(int socket, uint32_t tam) {
    char* str = malloc(tam);
    if (recv(socket, str, tam, MSG_WAITALL) <= 0) {
        free(str);
        return NULL;
    }
    return str;
}

// Función auxiliar para enviar respuesta OK
void enviar_ok(int socket) {
    int respuesta = htonl(OP_OK);
    ssize_t bytes_sent = send(socket, &respuesta, sizeof(int), MSG_NOSIGNAL);
    
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar OP_OK: %s", strerror(errno));
    } else {
        log_info(logger, "OP_OK enviado exitosamente (%zd bytes)", bytes_sent);
    }
}


// IMPLEMENTACIÓN COMPLETA DE LAS OPERACIONES DEL STORAGE

// Función auxiliar para crear estructura de directorios de un archivo
int create_file_structure(storage_t* storage, const char* filename, const char* tag) {
    char path[MAX_PATH_LENGTH * 2];
    int written;
    
    // Crear directorio del archivo
    written = snprintf(path, sizeof(path), "%s/%s/%s", storage->root_path, FILES_DIR, filename);
    if (written < 0 || written >= (int)sizeof(path)) {
        log_error(logger, "Path demasiado largo para archivo: %s/%s/%s", storage->root_path, FILES_DIR, filename);
        return -1;
    }
    if (mkdir(path, 0755) == -1 && errno != EEXIST) {
        log_error(logger, "Error al crear directorio del archivo %s: %s", filename, strerror(errno));
        return -1;
    }
    
    // Crear directorio del tag
    written = snprintf(path, sizeof(path), "%s/%s/%s/%s", storage->root_path, FILES_DIR, filename, tag);
    if (written < 0 || written >= (int)sizeof(path)) {
        log_error(logger, "Path demasiado largo para tag: %s/%s/%s/%s", storage->root_path, FILES_DIR, filename, tag);
        return -1;
    }
    if (mkdir(path, 0755) == -1 && errno != EEXIST) {
        log_error(logger, "Error al crear directorio del tag %s: %s", tag, strerror(errno));
        return -1;
    }
    
    // Crear directorio de bloques lógicos
    written = snprintf(path, sizeof(path), "%s/%s/%s/%s/%s", storage->root_path, FILES_DIR, filename, tag, LOGICAL_BLOCKS_DIR);
    if (written < 0 || written >= (int)sizeof(path)) {
        log_error(logger, "Path demasiado largo para bloques lógicos: %s/%s/%s/%s/%s", 
                 storage->root_path, FILES_DIR, filename, tag, LOGICAL_BLOCKS_DIR);
        return -1;
    }
    if (mkdir(path, 0755) == -1 && errno != EEXIST) {
        log_error(logger, "Error al crear directorio de bloques lógicos: %s", strerror(errno));
        return -1;
    }

    // Verificar que todos los directorios se crearon
    struct stat st;
    written = snprintf(path, sizeof(path), "%s/%s/%s/%s", storage->root_path, FILES_DIR, filename, tag);
    if (stat(path, &st) == -1) {
        log_error(logger, "El directorio del tag no se creó correctamente: %s", path);
        return -1;
    }
    
    written = snprintf(path, sizeof(path), "%s/%s/%s/%s/%s", storage->root_path, FILES_DIR, filename, tag, LOGICAL_BLOCKS_DIR);
    if (stat(path, &st) == -1) {
        log_error(logger, "El directorio de bloques lógicos no se creó correctamente: %s", path);
        return -1;
    }
    
    log_info(logger, "Estructura de archivo creada exitosamente para %s:%s", filename, tag);
    
    return 0;
}


// OPERACIONES PRINCIPALES

int storage_create_file(storage_t* storage, const char* filename, const char* tag) {
    pthread_mutex_lock(&storage->mutex);
    apply_operation_delay(storage);
    
    log_info(logger, "CREATE_FILE: Creando archivo %s con tag %s", filename, tag);
    
    // Verificar si el archivo ya existe - con verificación de longitud
    char file_path[MAX_PATH_LENGTH * 2];
    int written = snprintf(file_path, sizeof(file_path), "%s/%s/%s", 
             storage->root_path, FILES_DIR, filename);
    
    if (written < 0 || written >= (int)sizeof(file_path)) {
        log_error(logger, "CREATE_FILE: Path demasiado largo para %s/%s/%s", 
                 storage->root_path, FILES_DIR, filename);
        pthread_mutex_unlock(&storage->mutex);
        return -1;
    }
    
    if (access(file_path, F_OK) == 0) {
        log_error(logger, "CREATE_FILE: El archivo %s ya existe", filename);
        pthread_mutex_unlock(&storage->mutex);
        return -1;
    }
    
    // Crear estructura del archivo
    if (create_file_structure(storage, filename, tag) != 0) {
        log_error(logger, "CREATE_FILE: Error al crear estructura para %s:%s", filename, tag);
        pthread_mutex_unlock(&storage->mutex);
        return -1;
    }
    
    // Crear metadata en estado WORK_IN_PROGRESS sin bloques asignados
    char metadata_path[MAX_PATH_LENGTH * 2];
    written = snprintf(metadata_path, sizeof(metadata_path), "%s/%s/%s/%s/%s", 
             storage->root_path, FILES_DIR, filename, tag, METADATA_FILENAME);
    
    if (written < 0 || written >= (int)sizeof(metadata_path)) {
        log_error(logger, "CREATE_FILE: Path demasiado largo para metadata: %s/%s/%s/%s/%s", 
                 storage->root_path, FILES_DIR, filename, tag, METADATA_FILENAME);
        pthread_mutex_unlock(&storage->mutex);
        return -1;
    }
    
    
    // Verificar que el directorio del tag existe antes de crear metadata
    char tag_dir_path[MAX_PATH_LENGTH * 2];
    written = snprintf(tag_dir_path, sizeof(tag_dir_path), "%s/%s/%s/%s", 
             storage->root_path, FILES_DIR, filename, tag);
    
    if (written < 0 || written >= (int)sizeof(tag_dir_path)) {
        log_error(logger, "CREATE_FILE: Path demasiado largo para tag dir");
        pthread_mutex_unlock(&storage->mutex);
        return -1;
    }
    
    // Verificar que el directorio del tag se creó correctamente
    struct stat st;
    if (stat(tag_dir_path, &st) == -1) {
        log_error(logger, "CREATE_FILE: El directorio del tag no existe: %s", tag_dir_path);
        pthread_mutex_unlock(&storage->mutex);
        return -1;
    }
    
    log_info(logger, "CREATE_FILE: Creando metadata en: %s", metadata_path);
    
    // Crear el archivo de metadata manualmente primero
    FILE* metadata_file = fopen(metadata_path, "w");
    if (!metadata_file) {
        log_error(logger, "CREATE_FILE: Error al crear archivo metadata: %s", strerror(errno));
        pthread_mutex_unlock(&storage->mutex);
        return -1;
    }
    fclose(metadata_file);
    
    // Usar config_create con el path del archivo
    t_config* metadata = config_create(metadata_path);
    if (!metadata) {
        log_error(logger, "CREATE_FILE: Error al cargar configuración de metadata desde: %s", metadata_path);
        pthread_mutex_unlock(&storage->mutex);
        return -1;
    }

    config_set_value(metadata, "TAMAÑO", "0");
    config_set_value(metadata, "BLOCKS", "[]");
    config_set_value(metadata, "ESTADO", "WORK_IN_PROGRESS");

    if (!config_save(metadata)) {
        log_error(logger, "CREATE_FILE: Error al guardar metadata para %s:%s", filename, tag);
        config_destroy(metadata);
        pthread_mutex_unlock(&storage->mutex);
        return -1;
    }
    
    config_destroy(metadata);
    log_info(logger, "CREATE_FILE: Archivo %s:%s creado exitosamente", filename, tag);
    
    pthread_mutex_unlock(&storage->mutex);
    return 0;
}


void manejar_create_file(int socket_cliente) {
    log_info(logger, "Manejando CREATE_FILE");
    
    // Recibir filename
    char* filename = recibir_string_del_worker(socket_cliente);
    if (!filename) {
        log_error(logger, "Error al recibir filename en CREATE");
        int error = htonl(OP_ERROR);
        send(socket_cliente, &error, sizeof(int), MSG_NOSIGNAL);
        return;
    }

    log_info(logger, "Filename recibido: %s", filename);
    
    // Recibir tag
    char* tag = recibir_string_del_worker(socket_cliente);
    if (!tag) {
        free(filename);
        log_error(logger, "Error al recibir tag en CREATE");
        int error = htonl(OP_ERROR);
        send(socket_cliente, &error, sizeof(int), MSG_NOSIGNAL);
        return;
    }

    log_info(logger, "Tag recibido: %s", tag);
    
    log_info(logger, "CREATE_FILE recibido para: %s:%s", filename, tag);
    
    // Ejecutar operación
    int result = storage_create_file(global_storage, filename, tag);
    
    if (result == 0) {
        enviar_ok(socket_cliente);
        log_info(logger, "CREATE_FILE completado para: %s:%s", filename, tag);
    } else {
        int error = htonl(OP_ERROR);
        send(socket_cliente, &error, sizeof(int), MSG_NOSIGNAL);
        log_error(logger, "CREATE_FILE falló para: %s:%s", filename, tag);
    }
    
    free(filename);
    free(tag);
}

void manejar_read_page(int socket_cliente) {
    log_info(logger, "Manejando READ_PAGE");
    
    // Recibir file_tag
    char* file_tag = recibir_string_del_worker(socket_cliente);
    if (!file_tag) {
        log_error(logger, "Error al recibir file_tag en READ");
        int error = htonl(OP_ERROR);
        send(socket_cliente, &error, sizeof(int), MSG_NOSIGNAL);
        return;
    }
    
    // Recibir número de página
    uint32_t pagina_network;
    if (recv(socket_cliente, &pagina_network, sizeof(uint32_t), MSG_WAITALL) <= 0) {
        free(file_tag);
        int error = htonl(OP_ERROR);
        send(socket_cliente, &error, sizeof(int), MSG_NOSIGNAL);
        return;
    }
    uint32_t pagina = ntohl(pagina_network);
    
    log_info(logger, "READ_PAGE solicitado: %s, página: %u", file_tag, pagina);
    
    // Enviar respuesta OK
    enviar_ok(socket_cliente);
    
    // Enviar datos dummy (para testing)
    void* dummy_data = calloc(1, BLOCK_SIZE_BYTES);
    // Llenar con algún patrón para debug
    memset(dummy_data, 0xAA, BLOCK_SIZE_BYTES); // Patrón visible
    send(socket_cliente, dummy_data, BLOCK_SIZE_BYTES, MSG_NOSIGNAL);
    free(dummy_data);
    
    free(file_tag);
    log_info(logger, "READ_PAGE completado para: %s, página: %u", file_tag, pagina);
}

void manejar_write_page(int socket_cliente) {
    log_info(logger, "Manejando WRITE_PAGE");
    
    // Recibir file_tag
    char* file_tag = recibir_string_del_worker(socket_cliente);
    if (!file_tag) {
        log_error(logger, "Error al recibir file_tag en WRITE");
        int error = htonl(OP_ERROR);
        send(socket_cliente, &error, sizeof(int), MSG_NOSIGNAL);
        return;
    }
    
    // Recibir número de página
    uint32_t pagina_network;
    if (recv(socket_cliente, &pagina_network, sizeof(uint32_t), MSG_WAITALL) <= 0) {
        free(file_tag);
        int error = htonl(OP_ERROR);
        send(socket_cliente, &error, sizeof(int), MSG_NOSIGNAL);
        return;
    }
    uint32_t pagina = ntohl(pagina_network);
    
    // Recibir datos
    void* data = malloc(BLOCK_SIZE_BYTES);
    if (recv(socket_cliente, data, BLOCK_SIZE_BYTES, MSG_WAITALL) <= 0) {
        free(file_tag);
        free(data);
        int error = htonl(OP_ERROR);
        send(socket_cliente, &error, sizeof(int), MSG_NOSIGNAL);
        return;
    }
    
    log_info(logger, "WRITE_PAGE recibido: %s, página: %u, datos recibidos", file_tag, pagina);
    
    // TODO: Implementar lógica real de escritura
    // Por ahora solo confirmamos
    
    enviar_ok(socket_cliente);
    free(file_tag);
    free(data);
    log_info(logger, "WRITE_PAGE completado para: %s, página: %u", file_tag, pagina);
}

void manejar_truncate_file(int socket_cliente) {
    log_info(logger, "Manejando TRUNCATE_FILE");
    
    // Recibir file_tag
    char* file_tag = recibir_string_del_worker(socket_cliente);
    if (!file_tag) {
        log_error(logger, "Error al recibir file_tag en TRUNCATE");
        int error = htonl(OP_ERROR);
        send(socket_cliente, &error, sizeof(int), MSG_NOSIGNAL);
        return;
    }
    
    // Recibir nuevo tamaño
    uint32_t size_network;
    if (recv(socket_cliente, &size_network, sizeof(uint32_t), MSG_WAITALL) <= 0) {
        free(file_tag);
        int error = htonl(OP_ERROR);
        send(socket_cliente, &error, sizeof(int), MSG_NOSIGNAL);
        return;
    }
    uint32_t new_size = ntohl(size_network);
    
    log_info(logger, "TRUNCATE_FILE recibido: %s, nuevo tamaño: %u", file_tag, new_size);
    
    enviar_ok(socket_cliente);
    free(file_tag);
    log_info(logger, "TRUNCATE_FILE completado para: %s", file_tag);
}

void manejar_delete_file(int socket_cliente) {
    log_info(logger, "Manejando DELETE_FILE");
    
    char* file_tag = recibir_string_del_worker(socket_cliente);
    if (!file_tag) {
        log_error(logger, "Error al recibir file_tag en DELETE");
        int error = htonl(OP_ERROR);
        send(socket_cliente, &error, sizeof(int), MSG_NOSIGNAL);
        return;
    }
    
    log_info(logger, "DELETE_FILE recibido para: %s", file_tag);
    
    enviar_ok(socket_cliente);
    free(file_tag);
    log_info(logger, "DELETE_FILE completado para: %s", file_tag);
}

void manejar_tag_file(int socket_cliente) {
    log_info(logger, "Manejando TAG_FILE");
    
    // Recibir origen
    char* origen = recibir_string_del_worker(socket_cliente);
    if (!origen) {
        log_error(logger, "Error al recibir origen en TAG");
        int error = htonl(OP_ERROR);
        send(socket_cliente, &error, sizeof(int), MSG_NOSIGNAL);
        return;
    }
    
    // Recibir destino
    char* destino = recibir_string_del_worker(socket_cliente);
    if (!destino) {
        free(origen);
        log_error(logger, "Error al recibir destino en TAG");
        int error = htonl(OP_ERROR);
        send(socket_cliente, &error, sizeof(int), MSG_NOSIGNAL);
        return;
    }
    
    log_info(logger, "TAG_FILE recibido: %s -> %s", origen, destino);
    
    enviar_ok(socket_cliente);
    free(origen);
    free(destino);
    log_info(logger, "TAG_FILE completado: %s -> %s", origen, destino);
}

void manejar_commit_file(int socket_cliente) {
    log_info(logger, "Manejando COMMIT_FILE");
    
    char* file_tag = recibir_string_del_worker(socket_cliente);
    if (!file_tag) {
        log_error(logger, "Error al recibir file_tag en COMMIT");
        int error = htonl(OP_ERROR);
        send(socket_cliente, &error, sizeof(int), MSG_NOSIGNAL);
        return;
    }
    
    log_info(logger, "COMMIT_FILE recibido para: %s", file_tag);
    
    enviar_ok(socket_cliente);
    free(file_tag);
    log_info(logger, "COMMIT_FILE completado para: %s", file_tag);
}

void manejar_flush_file(int socket_cliente) {
    log_info(logger, "Manejando FLUSH_FILE");
    
    char* file_tag = recibir_string_del_worker(socket_cliente);
    if (!file_tag) {
        log_error(logger, "Error al recibir file_tag en FLUSH");
        int error = htonl(OP_ERROR);
        send(socket_cliente, &error, sizeof(int), MSG_NOSIGNAL);
        return;
    }
    
    log_info(logger, "FLUSH_FILE recibido para: %s", file_tag);
    
    enviar_ok(socket_cliente);
    free(file_tag);
    log_info(logger, "FLUSH_FILE completado para: %s", file_tag);
}







// FUNCIONES AUXILIARES PARA DELAY

void apply_operation_delay(storage_t* storage) {
    int delay_ms = config_get_int_value(storage->storage_config, "RETARDO_OPERACION");
    if (delay_ms > 0) {
        usleep(delay_ms * 1000);
    }
}

void apply_block_access_delay(storage_t* storage, size_t block_count) {
    int delay_per_block = config_get_int_value(storage->storage_config, "RETARDO_ACCESO_BLOQUE");
    if (delay_per_block > 0) {
        usleep(delay_per_block * block_count * 1000);
    }
}