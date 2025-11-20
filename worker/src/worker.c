#include "worker.h"
#include "queryHelper.h"  // Para ejecutar_instruccion
#include "memoryHelper.h" // Para memory_init

// Variables GLOBALES
t_log* logger = NULL;
t_config* config = NULL;
int socket_storage = -1;
int socket_master  = -1;
uint32_t BLOCK_SIZE_BYTES = 0;
char* WORKER_ID = NULL;
static bool IS_MOCK = false;

// ---- Inicialización ----
void iniciar_worker(char* config_path, char* log_path, char* worker_id) {
    iniciar_logger_worker();
    config = iniciar_config(config_path);
    
    // Verificar si existe MODE en la configuración (no asumir que siempre existe)
    if (config_has_property(config, "MODE")) {
        const char* mode = config_get_string_value(config, "MODE");
        IS_MOCK = (mode && strcmp(mode, "MOCK") == 0);
        if (IS_MOCK) {
            log_info(logger, "Modo MOCK activado - Conexiones reales deshabilitadas");
        }
    } else {
        IS_MOCK = false; // Por defecto, modo real
        log_info(logger, "Modo REAL activado - Conectando a módulos reales");
    }

    WORKER_ID = strdup(worker_id);
    log_info(logger, "Worker iniciado. ID: %s", WORKER_ID);
}

void iniciar_logger_worker(void)
{
    // Usar path relativo en lugar de absoluto
    logger = log_create("worker.log", "Worker", true, LOG_LEVEL_INFO);
    if (logger == NULL) {
        printf("No se pudo crear el logger\n");
        exit(1);
    }
    log_info(logger, "Logger del Worker inicializado");
}

t_config* iniciar_config(char* config_path)
{	
    // Primero buscar el archivo de configuración en ubicaciones relativas
    char* ubicaciones[] = {
        (char*)config_path,           // Ruta original
        "../worker.config",           // Un nivel arriba (desde bin/)
        "../../worker/worker.config", // Desde raíz del proyecto  
        "./worker.config",            // Directorio actual
        "worker.config",              // Solo el nombre
        NULL
    };
    
    FILE* archivo_encontrado = NULL;
    char* ruta_final = NULL;
    
    for (int i = 0; ubicaciones[i] != NULL; i++) {
        archivo_encontrado = fopen(ubicaciones[i], "r");
        if (archivo_encontrado != NULL) {
            ruta_final = ubicaciones[i];
            log_info(logger, "Archivo de configuración encontrado en: %s", ruta_final);
            fclose(archivo_encontrado);
            break;
        }
    }
    
    if (ruta_final == NULL) {
        log_error(logger, "Error: No se pudo encontrar worker.config en ninguna ubicación");
        return NULL;
    }

	t_config* nuevo_config = config_create(ruta_final);

	if(nuevo_config == NULL){
		log_error(logger, "Error al cargar el config desde: %s", ruta_final);
		return NULL;
	}

    // DEBUG: Mostrar propiedades cargadas
    log_info(logger, "=== DEBUG: Propiedades Worker cargadas ===");
    
    char* propiedades[] = {
        "IP_MASTER", "PUERTO_MASTER", "IP_STORAGE", "PUERTO_STORAGE",
        "TAM_MEMORIA", "RETARDO_MEMORIA", "ALGORITMO_REEMPLAZO", 
        "PATH_QUERIES", "LOG_LEVEL"
    };
    
    for (int i = 0; i < 9; i++) {
        if (config_has_property(nuevo_config, propiedades[i])) {
            char* valor = config_get_string_value(nuevo_config, propiedades[i]);
            log_info(logger, "  %s = %s", propiedades[i], valor ? valor : "NULL");
        } else {
            log_warning(logger, "  %s = NO ENCONTRADO", propiedades[i]);
        }
    }
    log_info(logger, "=== FIN DEBUG ===");

	return nuevo_config;
}

void iniciar_memoria(){
    uint32_t tam_memoria = config_get_int_value(config, "TAM_MEMORIA");
    uint32_t retardo = config_get_int_value(config, "RETARDO_MEMORIA");
    const char* algoritmo = config_get_string_value(config, "ALGORITMO_REEMPLAZO");
    uint32_t tam_pagina = BLOCK_SIZE_BYTES;

    log_info(logger, "Inicializando memoria interna: %u bytes, página=%u, retardo=%u ms, algoritmo=%s", tam_memoria, tam_pagina, retardo, algoritmo);

    memory_init(tam_memoria, tam_pagina, retardo, algoritmo);
}

// ---- Conectar y pedir block size al Storage ----
int conectar_storage(void) {
    //codigo para testear worker sin otros modulos
    if (IS_MOCK) { 
        log_info(logger, "[MOCK] Saltando conexión a Storage");
        return 0;
    }
    //

    char* ip_storage = config_get_string_value(config, "IP_STORAGE");
    char* puerto_storage_str = config_get_string_value(config, "PUERTO_STORAGE");
    int puerto_storage = atoi(puerto_storage_str);

    log_info(logger, "Intentando conectar al Storage %s:%d", ip_storage, puerto_storage);
    socket_storage = crear_conexion(logger, ip_storage, puerto_storage);
    if (socket_storage == -1) {
        log_error(logger, "No se pudo conectar al Storage");
        return -1;
    }
    log_info(logger, "Conexión con Storage establecida (%d)", socket_storage);
    return 0;
}

int handshake_storage_pedir_blocksize(void) {
    //codigo para testear worker sin otros modulos
    if (IS_MOCK) {
        BLOCK_SIZE_BYTES = (uint32_t) config_get_int_value(config, "BLOCK_SIZE_MOCK");
        log_info(logger, "[MOCK] BLOCK_SIZE=%u", BLOCK_SIZE_BYTES);
        return 0;
    }
    //

    // Enviar petición GET_BLOCK_SIZE
    log_info(logger, "Enviando GET_BLOCK_SIZE (100) al Storage");

    int cod_op = GET_BLOCK_SIZE;
    int cod_op_network = htonl(cod_op);
    
    ssize_t sent_bytes = send(socket_storage, &cod_op_network, sizeof(int), MSG_NOSIGNAL);
    log_info(logger, "Bytes enviados: %zd", sent_bytes);

    // Esperar respuesta
    log_info(logger, "Esperando respuesta del Storage...");
    
    int cod_respuesta;
    ssize_t bytes = recv(socket_storage, &cod_respuesta, sizeof(int), MSG_WAITALL);
    
    if (bytes <= 0) {
        log_error(logger, "Error al recibir respuesta del Storage");
        return -1;
    }
    
    cod_respuesta = ntohl(cod_respuesta);
    log_info(logger, "Código de operación recibido del Storage: %d", cod_respuesta);
    
    if (cod_respuesta != BLOCK_SIZE) {
        log_error(logger, "Handshake con Storage falló: esperaba %d (BLOCK_SIZE), recibió %d", 
                 BLOCK_SIZE, cod_respuesta);
        return -1;
    }

    // Recibir BLOCK_SIZE
    uint32_t block_size_network;
    bytes = recv(socket_storage, &block_size_network, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes <= 0) {
        log_error(logger, "Error al recibir BLOCK_SIZE del Storage");
        return -1;
    }
    
    BLOCK_SIZE_BYTES = ntohl(block_size_network);
    log_info(logger, "Handshake Storage OK. BLOCK_SIZE = %u bytes", BLOCK_SIZE_BYTES);

    return 0;
}

// ---- Conectar al Master y enviar ID ----
int conectar_master(void) {
    //codigo para testear worker sin otros modulos
    if (IS_MOCK) {
        log_info(logger, "[MOCK] Saltando conexión a Master");
        return 0;
    }
    //

    char* ip_master = config_get_string_value(config, "IP_MASTER");
    char* puerto_master_str = config_get_string_value(config, "PUERTO_MASTER");
    int puerto_master = atoi(puerto_master_str);

    log_info(logger, "Intentando conectar al Master %s:%d", ip_master, puerto_master);
    socket_master = crear_conexion(logger, ip_master, puerto_master);
    if (socket_master == -1) {
        log_error(logger, "No se pudo conectar al Master");
        return -1;
    }
    log_info(logger, "Conexión con Master establecida (%d)", socket_master);
    return 0;
}

int handshake_master_enviar_id(void) {
    //codigo para testear worker sin otros modulos
    if (IS_MOCK) {
        log_info(logger, "[MOCK] Handshake Master omitido");
        return 0;
    }
    //

    // Enviar HANDSHAKE_WORKER (102) al Master
    op_code cod_op = HANDSHAKE_WORKER;
    log_info(logger, "Enviando handshake al Master: código %d", cod_op);
    
    ssize_t bytes_sent = send(socket_master, &cod_op, sizeof(op_code), MSG_NOSIGNAL);
    
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar handshake al Master: %s", strerror(errno));
        return -1;
    }
    
    log_info(logger, "Handshake enviado al Master (%ld bytes)", bytes_sent);

    // Esperar confirmación del Master
    op_code respuesta;
    log_info(logger, "Esperando confirmación del Master...");
    
    ssize_t bytes_recv = recv(socket_master, &respuesta, sizeof(op_code), MSG_WAITALL);
    
    if (bytes_recv <= 0) {
        log_error(logger, "Error al recibir confirmación del Master: %s", strerror(errno));
        return -1;
    }
    
    log_info(logger, "Respuesta recibida del Master: código %d", respuesta);
    
    if (respuesta == CONFIRMATION) {
        log_info(logger, "✓ Confirmación recibida correctamente del Master");
        return 0;
    } else {
        log_error(logger, "✗ Respuesta inesperada del Master: esperaba %d (CONFIRMATION), recibió %d", 
                 CONFIRMATION, respuesta);
        return -1;
    }
}

// ---- Placeholder: bucle para recibir mensajes del Master ----
void bucle_escuchar_master(void) {
    log_info(logger, "Entrando al loop de escucha del Master...");
    while (1) {
        log_info(logger, "Esperando operación del Master...");
        op_code cod = recibir_operacion(logger, socket_master);
        if (cod == -1) {
            log_warning(logger, "Se perdió la conexión con Master");
            break;
        }

        log_info(logger, "Operación recibida del Master: %d", cod);

        switch (cod) {
            case EJECUTAR_QUERY: {  // Cambiar de ASSIGN_QUERY a EJECUTAR_QUERY
                log_info(logger, "Recibida orden EJECUTAR_QUERY");

                // Recibir el paquete con los campos serializados (query_id, pc, tam_path, path)
                t_list* elementos = recibir_paquete(logger, socket_master);
                if (elementos == NULL) {
                    log_error(logger, "Error al recibir paquete EJECUTAR_QUERY");
                    break;
                }

                // Esperamos 4 elementos: int id, int pc, int tam_path, char[path]
                if (list_size(elementos) < 3) {
                    log_error(logger, "Paquete EJECUTAR_QUERY incompleto");
                    list_destroy_and_destroy_elements(elementos, free);
                    break;
                }

                t_query query;
                // Elemento 0: query id
                void* el0 = list_get(elementos, 0);
                memcpy(&query.id, el0, sizeof(int));

                // Elemento 1: pc
                void* el1 = list_get(elementos, 1);
                memcpy(&query.pc, el1, sizeof(int));

                // Elemento 2: puede ser tam_path o directamente el path (depende de cómo se serializó)
                // En nuestro Master serializamos tam_path (uint32_t) y luego el path como elemento separado.
                char* path_str = NULL;
                if (list_size(elementos) >= 4) {
                    // elemento 2 = tam_path, elemento 3 = path
                    void* el2 = list_get(elementos, 2);
                    uint32_t tam_path = 0;
                    memcpy(&tam_path, el2, sizeof(uint32_t));
                    void* el3 = list_get(elementos, 3);
                    path_str = strdup((char*)el3);
                } else {
                    // Si no hay elemento de tam_path, tomar directamente el tercer elemento como string
                    void* el2 = list_get(elementos, 2);
                    path_str = strdup((char*)el2);
                }

                query.path = path_str;

                log_info(logger, "Query ID recibido: %u", query.id);
                log_info(logger, "PC recibido: %u", query.pc);
                log_info(logger, "Path recibido: %s", query.path);

                log_info(logger, "## Query %u: Se recibe la Query. El path de operaciones es: %s", 
                         query.id, query.path);

                // Ejecutar la query
                ejecutar_query(&query);

                free(query.path);

                // Liberar elementos
                list_destroy_and_destroy_elements(elementos, free);
                break;
            }

            case DESALOJAR_QUERY: {
                log_info(logger, "Recibida orden DESALOJAR_QUERY");
                // TODO: Implementar desalojo
                // Enviar PC actual al Master
                int pc_actual = 0; // Obtener PC real de la query en ejecución
                send(socket_master, &pc_actual, sizeof(int), MSG_NOSIGNAL);
                break;
            }

            default:
                log_warning(logger, "Cod_op no reconocido desde Master: %d", cod);
                break;
        }
    }
}

// ---- Ejecutar Query ----
void ejecutar_query(t_query* q) {
    const char* base_path = config_get_string_value(config, "PATH_QUERIES");
    char fullpath[PATH_MAX];
    
    snprintf(fullpath, sizeof(fullpath), "%s/%s", base_path, q->path);
    // DEBUG: Mostrar las rutas
    log_info(logger, "## Query %u: Base path configurado: '%s'", q->id, base_path);
    log_info(logger, "## Query %u: Path recibido del Master: '%s'", q->id, q->path);
    log_info(logger, "## Query %u: Ruta completa: '%s'", q->id, fullpath);
    
    // Verificar si el directorio base existe
    struct stat st;
    if (stat(base_path, &st) == -1) {
        log_error(logger, "## Query %u: El directorio base no existe: %s", q->id, base_path);
        return;
    }
    
    // Verificar si el archivo existe
    if (access(fullpath, F_OK) == -1) {
        log_error(logger, "## Query %u: El archivo no existe: %s", q->id, fullpath);
        return;
    }

    FILE* file = fopen(fullpath, "r");
    if (!file) {
        log_error(logger, "No se pudo abrir la query: %s", fullpath);
        return;
    }

    char* line = NULL;
    size_t len = 0;
    uint32_t pc = 0;

    while (getline(&line, &len, file) != -1) {
        pc++;
        if (pc < q->pc) continue;  // Para incluir la instrucción actual
        
        line[strcspn(line, "\n")] = '\0'; // limpiar salto de línea
        if (strlen(line) == 0) continue;  // ignorar líneas vacías

        log_info(logger, "## Query %u: FETCH - Program Counter: %u - %s", q->id, pc, line);
        ejecutar_instruccion(q->id, line);
        log_info(logger, "## Query %u: - Instrucción realizada: %s", q->id, line);

    }

    free(line);
    fclose(file);
    log_info(logger, "## Query %u: Finalizada.", q->id);
}


// ---- Cleanup ----
void finalizar_worker(void) {
    if (socket_master != -1) liberar_conexion(socket_master);
    if (socket_storage != -1) liberar_conexion(socket_storage);

    memory_destroy();

    if (config) config_destroy(config);
    if (logger) log_destroy(logger);
    if (WORKER_ID) free(WORKER_ID);    
}

// Función para recibir respuesta simple del Storage (OK/ERROR)
bool recibir_respuesta_storage_simple(t_log* logger, int socket) {
    int respuesta_network;
    ssize_t bytes_recv = recv(socket, &respuesta_network, sizeof(int), MSG_WAITALL);
    
    if (bytes_recv <= 0) {
        log_error(logger, "Error al recibir respuesta del Storage: %zd bytes", bytes_recv);
        return false;
    }

    // Asegurar que recibimos exactamente 4 bytes
    if (bytes_recv != sizeof(int)) {
        log_error(logger, "Respuesta incompleta: recibidos %zd bytes de %zu", 
                 bytes_recv, sizeof(int));
        return false;
    }
    
    // Convertir de network byte order a host byte order
    int respuesta = ntohl(respuesta_network);
    
    log_info(logger, "Respuesta recibida del Storage: código %d (network: %d)", respuesta, respuesta_network);
    
    // Mostrar qué valor se está recibiendo
    if (respuesta == OP_OK) {
        log_info(logger, "Operación exitosa en Storage (OP_OK=%d)", OP_OK);
        return true;
    } else if (respuesta == OP_ERROR) {
        log_error(logger, "Operación falló en Storage (OP_ERROR=%d)", OP_ERROR);
        return false;
    } else {
        log_error(logger, "Código de respuesta desconocido: %d (esperaba %d o %d)", 
                 respuesta, OP_OK, OP_ERROR);
        return false;
    }
}

// Función para recibir página del Storage (para READ/WRITE)
t_buffer* recibir_pagina_storage(t_log* logger, int socket) {
    // Primero recibir el código de operación
    int cod_op_network;
    ssize_t bytes_recv = recv(socket, &cod_op_network, sizeof(int), MSG_WAITALL);
    
    if (bytes_recv <= 0) {
        log_error(logger, "Error al recibir código OP del Storage");
        return NULL;
    }
    
    // Convertir de network byte order
    int cod_op = ntohl(cod_op_network);
    log_info(logger, "Recibido cod_op: %d (network: %d)", cod_op, cod_op_network);
    
    if (cod_op != OP_OK) {
        log_error(logger, "Storage respondió con error: %d", cod_op);
        return NULL;
    }
    
    // Luego recibir el tamaño del buffer
    uint32_t size_network;
    bytes_recv = recv(socket, &size_network, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv <= 0) {
        log_error(logger, "Error al recibir tamaño del buffer");
        return NULL;
    }
    
    // Convertir de network byte order
    uint32_t size = ntohl(size_network);
    log_info(logger, "Tamaño del buffer a recibir: %u bytes", size);
    
    if (size == 0 || size > 1000000) { // Límite razonable
        log_error(logger, "Tamaño de buffer inválido: %u", size);
        return NULL;
    }
    
    // Recibir los datos
    t_buffer* buffer = malloc(sizeof(t_buffer));
    if (!buffer) {
        log_error(logger, "Error al allocar buffer");
        return NULL;
    }
    
    buffer->size = size;
    buffer->stream = malloc(size);
    
    if (!buffer->stream) {
        log_error(logger, "Error al allocar stream del buffer");
        free(buffer);
        return NULL;
    }
    
    bytes_recv = recv(socket, buffer->stream, size, MSG_WAITALL);
    if (bytes_recv <= 0) {
        log_error(logger, "Error al recibir datos del buffer: %zd bytes de %u", bytes_recv, size);
        free(buffer->stream);
        free(buffer);
        return NULL;
    }
    
    log_info(logger, "Página recibida exitosamente: %u bytes", size);
    return buffer;
}