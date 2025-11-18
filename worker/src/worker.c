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
    t_paquete* p = crear_paquete(GET_BLOCK_SIZE, logger);
    enviar_paquete(p, socket_storage);
    eliminar_paquete(p);

    // Esperar respuesta: BLOCK_SIZE
    int cod = recibir_operacion(logger, socket_storage);
    if (cod != BLOCK_SIZE) {
        log_error(logger, "Handshake con Storage falló: codigo recibido %d", cod);
        return -1;
    }

    void* buffer_data;
    int cod_op = recibir_paquete_completo(logger, socket_storage, &buffer_data);
    if (cod_op <= 0) {
        log_error(logger, "Error al recibir paquete BLOCK_SIZE");
        return -1;
    }

    // Crear estructura t_paquete manualmente
    t_paquete* resp = malloc(sizeof(t_paquete));
    resp->codigo_operacion = cod_op;
    resp->buffer = malloc(sizeof(t_buffer));
    resp->buffer->size = sizeof(uint32_t); // Asumiendo que BLOCK_SIZE es uint32_t
    resp->buffer->stream = buffer_data;

    if (resp->buffer->size != sizeof(uint32_t)) {
        log_error(logger, "Tamaño de BLOCK_SIZE inválido: %u", resp->buffer->size);
        eliminar_paquete(resp);
        return -1;
    }

    uint32_t size;
    memcpy(&size, resp->buffer->stream, sizeof(uint32_t)); // Acceder al stream
    BLOCK_SIZE_BYTES = size;
    
    log_info(logger, "Handshake Storage OK. BLOCK_SIZE = %u bytes", BLOCK_SIZE_BYTES);
    eliminar_paquete(resp);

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

    // Enviar HANDSHAKE_WORKER con el ID del worker
    t_paquete* p = crear_paquete(HANDSHAKE_WORKER, logger);
    agregar_a_paquete(p, WORKER_ID, strlen(WORKER_ID) + 1);
    enviar_paquete(p, socket_master);
    eliminar_paquete(p);

    // opcional: esperar confirmación del master (si implementaste)
    int cod = recibir_operacion(logger, socket_master);
    if (cod == CONFIRMATION) {
        void* buffer_data;
        int cod_op = recibir_paquete_completo(logger, socket_master, &buffer_data);
        if (cod_op <= 0) {
            log_error(logger, "Error al recibir paquete de confirmación");
            return -1;
        }
        t_paquete* resp = malloc(sizeof(t_paquete));
        resp->codigo_operacion = cod_op;
        resp->buffer = malloc(sizeof(t_buffer));
        resp->buffer->size = sizeof(uint8_t); // Para confirmación de 1 byte
        resp->buffer->stream = buffer_data;
        if (resp && resp->buffer && resp->buffer->size == sizeof(uint8_t)) {
            uint8_t ok = *((uint8_t*) resp->buffer->stream); // Acceder al stream
            eliminar_paquete(resp);
            if (ok) {
                log_info(logger, "Master confirmó handshake del Worker %s", WORKER_ID);
                return 0;
            } else {
                log_warning(logger, "Master rechazó handshake del Worker");
                return -1;
            }
        } else {
            if (resp) eliminar_paquete(resp);
            log_warning(logger, "Confirmación del Master inválida");
            return -1;
        }
    } else {
        // Si no se espera confirmación, no es fatal; dejamos continuar.
        log_info(logger, "Handshake Master enviado (no se recibió CONFIRMATION, cod=%d).", cod);
        return 0;
    }
}

// ---- Placeholder: bucle para recibir mensajes del Master ----
void bucle_escuchar_master(void) {
    log_info(logger, "Entrando al loop de escucha del Master...");
    while (1) {
        int cod = recibir_operacion(logger, socket_master);
        if (cod == -1) {
            log_warning(logger, "Se perdió la conexión con Master");
            break;
        }

        switch (cod) {
            case ASSIGN_QUERY: {
                void* buffer_data;
                int cod_op = recibir_paquete_completo(logger, socket_master, &buffer_data);
                if (cod_op <= 0) {
                    log_error(logger, "Error al recibir paquete ASSIGN_QUERY");
                    break;
                }
                t_paquete* paquete = malloc(sizeof(t_paquete));
                paquete->codigo_operacion = cod_op;
                paquete->buffer = malloc(sizeof(t_buffer));
                paquete->buffer->stream = buffer_data;

                if (!paquete) break;

                log_info(logger, "Recibida orden ASSIGN_QUERY");                
                t_query query;
               
                int offset = 0;
                memcpy(&query.id, (char*)paquete->buffer->stream + offset, sizeof(uint32_t));
                offset += sizeof(uint32_t);
                memcpy(&query.pc, (char*)paquete->buffer->stream + offset, sizeof(uint32_t));
                offset += sizeof(uint32_t);
                query.path = strdup((char*)paquete->buffer->stream + offset);

                log_info(logger, "## Query %u: Se recibe la Query. El path de operaciones es: %s", query.id, query.path);

                ejecutar_query(&query);

                free(query.path);
                eliminar_paquete(paquete);
                break;
            }
            // manejar desalojos, por ejemplo:
            // case DESALOJO: ...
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
    log_info(logger, "## Query %u: Se recibe la Query. El path de operaciones es: %s", q->id, fullpath);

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

        // TODO: parsear y ejecutar realmente cada instrucción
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

// Función para recibir respuesta simple del Storage (solo código OP_OK)
bool recibir_respuesta_storage_simple(t_log* logger, int socket) {
    void* buffer_data;
    int cod_op = recibir_paquete_completo(logger, socket, &buffer_data);
    
    bool resultado = (cod_op == OP_OK);
    
    if (buffer_data) free(buffer_data);
    return resultado;
}

// Función para recibir página del Storage (para READ/WRITE)
t_buffer* recibir_pagina_storage(t_log* logger, int socket) {
    void* buffer_data;
    int cod_op = recibir_paquete_completo(logger, socket, &buffer_data);
    
    if (cod_op != OP_OK || !buffer_data) {
        if (buffer_data) free(buffer_data);
        return NULL;
    }
    
    // Crear estructura t_buffer para la página
    t_buffer* buffer = malloc(sizeof(t_buffer));
    buffer->size = BLOCK_SIZE_BYTES; // Las páginas siempre son del tamaño del bloque
    buffer->stream = buffer_data;
    
    return buffer;
}