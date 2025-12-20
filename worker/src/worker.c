
#include "queryHelper.h"
#include "memoryHelper.h"

// VARIABLES GLOBALES
t_log* logger = NULL;
t_config* config = NULL;
int socket_storage = -1;
int socket_master = -1;
uint32_t WORKER_BLOCK_SIZE = 0;
char* WORKER_ID = NULL;
static bool IS_MOCK = false;
int query_actual_id = -1;

// Estado thread-safe del worker
t_worker_state* worker_state = NULL;




// GESTIÓN DE ESTADO THREAD-SAFE


recv_result_t recv_con_verificacion_desalojo(int socket, void* buffer, size_t size) {
    while (1) {
        // 1. Verificar desalojo ANTES de intentar recv
        pthread_mutex_lock(&worker_state->mutex);
        bool debe_desalojar = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (debe_desalojar) {
            log_warning(logger, "⚠️ Recv interrumpido por desalojo");
            return RECV_INTERRUPTED;
        }
        
        // 2. Intentar recv NO BLOQUEANTE
        ssize_t bytes = recv(socket, buffer, size, MSG_DONTWAIT);
        
        if (bytes > 0) {
            return RECV_SUCCESS;
        } else if (bytes == 0) {
            return RECV_DISCONNECTED;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            // No hay datos - esperar brevemente con yield
            // NOTA: Esto es aceptable porque:
            // - Se verifica desalojo en cada iteración
            // - sched_yield() es más eficiente que usleep(1000)
            // - El loop termina rápidamente cuando hay datos o desalojo
            sched_yield();
            continue;
        } else {
            return RECV_ERROR;
        }
    }
}


void worker_state_init(void) {
    worker_state = malloc(sizeof(t_worker_state));
    pthread_mutex_init(&worker_state->mutex, NULL);
    pthread_cond_init(&worker_state->cond_desalojo, NULL);
    pthread_cond_init(&worker_state->cond_ejecucion, NULL);
    pthread_cond_init(&worker_state->cond_instruccion_completada, NULL);  // ← AGREGAR
    pthread_cond_init(&worker_state->cond_respuesta, NULL);
    
    worker_state->ejecutando_query = false;
    worker_state->ejecutando_instruccion = false;          
    worker_state->query_finalizada_naturalmente = false;     
    worker_state->query_actual_id = 0;
    worker_state->current_pc = 0;
    worker_state->debe_desalojar = false;
    worker_state->cancelar_envios = false;
    worker_state->desalojo_en_progreso = false;
    worker_state->ejecucion_detenida = false;
    worker_state->master_esperando_contexto = false;
    worker_state->esperando_respuesta_storage = false;
    worker_state->respuesta_storage_lista = false;
    worker_state->pc_a_enviar = 0;
    worker_state->query_path = NULL;
    worker_state->query_file = NULL;
    worker_state->buffer_pendiente = NULL;
    worker_state->buffer_size = 0;
    worker_state->hilo_ejecucion = 0;
    
    log_info(logger, "Estado del worker inicializado (thread-safe)");
}

void worker_state_destroy(void) {
    if (!worker_state) return;
    
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->query_path) {
        free(worker_state->query_path);
    }
    if (worker_state->query_file) {
        fclose(worker_state->query_file);
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    pthread_mutex_destroy(&worker_state->mutex);
    free(worker_state);
    worker_state = NULL;
}

void worker_state_set_ejecutando(uint32_t query_id, uint32_t pc, const char* path) {
    pthread_mutex_lock(&worker_state->mutex);
    
    worker_state->ejecutando_query = true;
    worker_state->query_actual_id = query_id;
    worker_state->current_pc = pc;
    worker_state->debe_desalojar = false;
    worker_state->cancelar_envios = false;        // Limpiar flag que pudo haber quedado por un desalojo previo
    worker_state->desalojo_en_progreso = false;  // Asegurar que no se piense que hay un desalojo en curso
    
    if (worker_state->query_path) {
        free(worker_state->query_path);
    }
    worker_state->query_path = strdup(path);
    
    pthread_mutex_unlock(&worker_state->mutex);
    
    log_info(logger, "Estado: Ejecutando Query %u desde PC=%u", query_id, pc);
}

void worker_state_clear(void) {
    pthread_mutex_lock(&worker_state->mutex);
    
    worker_state->ejecutando_query = false;
    worker_state->query_actual_id = 0;
    worker_state->current_pc = 0;
    worker_state->debe_desalojar = false;
    worker_state->cancelar_envios = false;
    
    if (worker_state->query_path) {
        free(worker_state->query_path);
        worker_state->query_path = NULL;
    }
    
    if (worker_state->query_file) {
        fclose(worker_state->query_file);
        worker_state->query_file = NULL;
    }

    // Limpiar buffer pendiente si existe
    if (worker_state->buffer_pendiente) {
        free(worker_state->buffer_pendiente);
        worker_state->buffer_pendiente = NULL;
        worker_state->buffer_size = 0;
    }
    
    pthread_mutex_unlock(&worker_state->mutex);
    
    log_info(logger, "Estado: Worker liberado");
}

uint32_t worker_state_get_pc(void) {
    pthread_mutex_lock(&worker_state->mutex);
    uint32_t pc = worker_state->current_pc;
    pthread_mutex_unlock(&worker_state->mutex);
    return pc;
}

void worker_state_set_pc(uint32_t pc) {
    pthread_mutex_lock(&worker_state->mutex);
    worker_state->current_pc = pc;
    pthread_mutex_unlock(&worker_state->mutex);
}

bool worker_state_debe_desalojar(void) {
    pthread_mutex_lock(&worker_state->mutex);
    bool debe = worker_state->debe_desalojar;
    pthread_mutex_unlock(&worker_state->mutex);
    return debe;
}

void worker_state_señalar_desalojo(void) {
    pthread_mutex_lock(&worker_state->mutex);
    worker_state->debe_desalojar = true;
    pthread_mutex_unlock(&worker_state->mutex);
    
    log_warning(logger, "⚠️ SEÑAL DE DESALOJO ACTIVADA");
}


// Solo el hilo de escucha llama a esta función
void enviar_contexto_desalojo_a_master(uint32_t pc) {
    log_info(logger, "📤 ENVIANDO CONTEXTO DE DESALOJO AL MASTER - PC=%u", pc);
    
    // 1. Enviar código de operación CONTEXTO_DESALOJO
    op_code cod_op_contexto = CONTEXTO_DESALOJO;
    ssize_t bytes = send(socket_master, &cod_op_contexto, sizeof(op_code), MSG_NOSIGNAL);
    
    if (bytes <= 0) {
        log_error(logger, "Error al enviar código de contexto al Master");
        return;
    }
    
    // 2. Enviar el PC
    uint32_t pc_network = htonl(pc);
    bytes = send(socket_master, &pc_network, sizeof(uint32_t), MSG_NOSIGNAL);
    
    if (bytes <= 0) {
        log_error(logger, "Error al enviar PC al Master");
    } else {
        log_info(logger, "✅ Contexto de desalojo enviado correctamente: PC=%u", pc);
    }
}

// HILO DE ESCUCHA DEL MASTER (NO BLOQUEANTE)
void* thread_escuchar_master(void* arg) {
    log_info(logger, "🎧 Hilo de escucha del Master iniciado");
    
    while (1) {
        log_debug(logger, "Esperando operación del Master...");
        
        op_code cod = recibir_operacion(logger, socket_master);
        
        if (cod == -1) {
            log_error(logger, "❌ Conexión con Master perdida");
            break;
        }

        log_info(logger, "📨 Operación recibida del Master: %d", cod);

        switch (cod) {
            case EJECUTAR_QUERY: {
                log_info(logger, "═══════════════════════════════════════════════");
                log_info(logger, "📋 RECIBIDO EJECUTAR_QUERY");
                
                // Recibir paquete con query_id, pc, path
                t_list* elementos = recibir_paquete(logger, socket_master);
                if (!elementos || list_size(elementos) < 3) {
                    log_error(logger, "Paquete EJECUTAR_QUERY incompleto");
                    if (elementos) list_destroy_and_destroy_elements(elementos, free);
                    break;
                }

                // Parsear datos
                int query_id_raw;
                memcpy(&query_id_raw, list_get(elementos, 0), sizeof(int));
                uint32_t query_id = query_id_raw;

                uint32_t pc_inicial;
                memcpy(&pc_inicial, list_get(elementos, 1), sizeof(uint32_t));

                char* path = NULL;
                if (list_size(elementos) >= 4) {
                    // Formato: [id, pc, tam_path, path]
                    path = strdup((char*)list_get(elementos, 3));
                } else {
                    // Formato: [id, pc, path]
                    path = strdup((char*)list_get(elementos, 2));
                }

                log_info(logger, "Query ID: %u | PC inicial: %u | Path: %s", 
                         query_id, pc_inicial, path);

                // Crear tarea para el hilo de ejecución
                t_query_task* task = malloc(sizeof(t_query_task));
                task->query_id = query_id;
                task->pc_inicial = pc_inicial;
                task->path = path;

                // Crear hilo de ejecución
                pthread_t thread_exec;
                if (pthread_create(&thread_exec, NULL, thread_ejecutar_query, task) != 0) {
                    log_error(logger, "Error al crear hilo de ejecución");
                    free(path);
                    free(task);
                } else {
                    pthread_detach(thread_exec);
                    log_info(logger, "✅ Hilo de ejecución creado para Query %u", query_id);
                }

                list_destroy_and_destroy_elements(elementos, free);
                break;
            }

            case DESALOJAR_QUERY: {
                log_warning(logger, "🚨 DESALOJO recibido");
                
                pthread_mutex_lock(&worker_state->mutex);
                
                if (!worker_state->ejecutando_query) {
                    log_warning(logger, "No hay query en ejecución");
                    pthread_mutex_unlock(&worker_state->mutex);
                    enviar_contexto_desalojo_a_master(0);
                    break;
                }

                uint32_t query_id = worker_state->query_actual_id;
                uint32_t pc_actual = worker_state->current_pc;
                
                log_info(logger, "📌 Query: %u | PC: %u", query_id, pc_actual);
                
                // ✅ SOLUCIÓN: NO ESPERAR - Enviar PC inmediatamente
                // Marcar que hay un desalojo en progreso y bloquear envíos
                worker_state->debe_desalojar = true;
                worker_state->desalojo_en_progreso = true;
                worker_state->cancelar_envios = true;
                
                // Tomar snapshot del PC actual
                uint32_t pc_snapshot = worker_state->current_pc;
                
                pthread_mutex_unlock(&worker_state->mutex);
                
                // ✅ ENVIAR INMEDIATAMENTE SIN ESPERAR
                log_info(logger, "📤 Enviando CONTEXTO inmediato - PC=%u", pc_snapshot);
                enviar_contexto_desalojo_a_master(pc_snapshot);

                // Contexto enviado: permitir envíos futuros (el desalojo sigue marcado hasta que
                // el hilo de ejecución confirme el paro). Limpiar solo el flag de bloqueo
                // de envíos para evitar quedarse permanentemente bloqueado.
                pthread_mutex_lock(&worker_state->mutex);
                worker_state->cancelar_envios = false;
                pthread_mutex_unlock(&worker_state->mutex);

                log_warning(logger, "═══════════════════════════════════════════════");
                log_info(logger, "✅ Worker listo para recibir nueva query");
                
                // El thread de ejecución se detendrá cuando detecte la señal
                // No necesitamos esperar aquí
                break;
            }
            
            default:
                log_warning(logger, "Operación desconocida: %d", cod);
                break;
        }
    }
    
    return NULL;
}

// HILO DE EJECUCIÓN DE QUERY (INTERRUPTIBLE)
void* thread_ejecutar_query(void* arg) {
    t_query_task* task = (t_query_task*)arg;
    
    pthread_mutex_lock(&worker_state->mutex);
    worker_state->hilo_ejecucion = pthread_self();
    pthread_mutex_unlock(&worker_state->mutex);
    
    log_info(logger, "   Iniciando ejecución de Query %u desde PC=%u", 
             task->query_id, task->pc_inicial);
    
    // Establecer estado
    worker_state_set_ejecutando(task->query_id, task->pc_inicial, task->path);
    
    // Ejecutar query (interruptible)
    ejecutar_query_interruptible(task);
    
    // Limpiar estado
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->ejecutando_query) {
        worker_state_clear();
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    // Liberar memoria
    free(task->path);
    free(task);
    
    return NULL;
}

bool ejecutar_instruccion_interruptible(uint32_t id, const char* line, uint32_t pc) {
    // Verificar desalojo antes de comenzar
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar || worker_state->cancelar_envios) {
        pthread_mutex_unlock(&worker_state->mutex);
        return false;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    if (!line || strlen(line) == 0) return true;

    char* copia = strdup(line);
    char* token = strtok(copia, " ");
    if (!token) {
        free(copia);
        return true;
    }

    t_query_instruccion inst = instruccion_from_string(token);
    
    char* arg1 = strtok(NULL, " ");
    char* arg2 = strtok(NULL, " ");
    char* arg3 = strtok(NULL, " ");

    bool resultado = true;
    
    switch (inst) {
        case QUERY_INST_CREATE:
            if (arg1) {
                //resultado = ejecutar_CREATE_interruptible(id, arg1, pc);
            } else {
                log_error(logger, "CREATE requiere parámetro file:tag");
                resultado = false;
            }
            break;
            
        case QUERY_INST_READ:
            if (arg1 && arg2 && arg3) {
                resultado = ejecutar_READ_interruptible(id, arg1, arg2, arg3, pc);
            } else {
                log_error(logger, "READ requiere 3 parámetros");
                resultado = false;
            }
            break;
            
        // ... otros casos similares
            
        default:
            resultado = ejecutar_instruccion(id, line, pc);
            break;
    }

    free(copia);
    return resultado;
}

void ejecutar_query_interruptible(t_query_task* task) {
    log_info(logger, "═══════════════════════════════════════════════");
    log_info(logger, "   INICIANDO Query %u desde PC=%u", task->query_id, task->pc_inicial);
    log_info(logger, "Path: %s", task->path);
    log_info(logger, "═══════════════════════════════════════════════");

    // ✅ INICIALIZAR ESTADO
    pthread_mutex_lock(&worker_state->mutex);
    worker_state->query_finalizada_naturalmente = false;
    pthread_mutex_unlock(&worker_state->mutex);

    // Abrir archivo
    FILE* file = fopen(task->path, "r");
    if (!file) {
        log_error(logger, "No se pudo abrir archivo: %s", task->path);
        enviar_error_a_master(task->query_id, "No se pudo abrir archivo de query");
        return;
    }

    char* line = NULL;
    size_t len = 0;
    uint32_t pc_linea = 0;
    bool query_exitosa = true;

    enviar_notificacion_lectura_master(task->query_id);

    // CICLO DE EJECUCIÓN
    while (getline(&line, &len, file) != -1) {
        line[strcspn(line, "\n")] = '\0';
        
        if (strlen(line) == 0 || line[0] == '#') {
            continue;
        }

        if (pc_linea >= task->pc_inicial) {
            
            // ✅ VERIFICAR DESALOJO ANTES DE EJECUTAR
            pthread_mutex_lock(&worker_state->mutex);
            if (worker_state->debe_desalojar) {
                log_warning(logger, "Desalojo detectado antes de ejecutar PC=%u", pc_linea);
                
                worker_state->pc_a_enviar = pc_linea;
                worker_state->ejecutando_query = false;
                
                // ✅✅✅ SEÑALIZAR EN cond_desalojo (LA CORRECTA) ✅✅✅
                pthread_cond_signal(&worker_state->cond_desalojo);
                
                pthread_mutex_unlock(&worker_state->mutex);
                free(line);
                fclose(file);
                return;
            }
            
            // Marcar ejecución
            worker_state->ejecutando_instruccion = true;
            worker_state->current_pc = pc_linea;
            pthread_mutex_unlock(&worker_state->mutex);

            // Ejecutar instrucción
            if (!ejecutar_instruccion_interruptible(task->query_id, line, pc_linea)) {
                log_error(logger, "Error crítico en instrucción PC=%u", pc_linea);
                query_exitosa = false;
                break;
            }

            log_info(logger, "## Query %u: ✓ Instrucción PC=%u completada", 
                     task->query_id, pc_linea);

            // ✅ MARCAR FIN DE INSTRUCCIÓN
            pthread_mutex_lock(&worker_state->mutex);
            worker_state->ejecutando_instruccion = false;
            
            // ✅ VERIFICAR DESALOJO DESPUÉS DE EJECUTAR
            if (worker_state->debe_desalojar) {
                log_warning(logger, "Desalojo detectado después de ejecutar PC=%u", pc_linea);
                
                worker_state->pc_a_enviar = pc_linea + 1;
                worker_state->ejecutando_query = false;
                
                // ✅✅✅ SEÑALIZAR EN cond_desalojo (LA CORRECTA) ✅✅✅
                pthread_cond_signal(&worker_state->cond_desalojo);
                
                pthread_mutex_unlock(&worker_state->mutex);
                free(line);
                fclose(file);
                return;  // ← SALIR SIN ENVIAR END
            }
            
            // Actualizar PC
            worker_state->current_pc = pc_linea + 1;
            pthread_mutex_unlock(&worker_state->mutex);
        }
        
        pc_linea++;
    }
    
    free(line);
    fclose(file);

    // ✅ FINALIZACIÓN NATURAL
    pthread_mutex_lock(&worker_state->mutex);
    
    if (worker_state->debe_desalojar) {
        // Desalojo llegó al final
        worker_state->ejecutando_query = false;
        pthread_cond_signal(&worker_state->cond_desalojo);  // ✅ Señalizar correcta
        pthread_mutex_unlock(&worker_state->mutex);
        return;
    }
    
    // Marcar finalización natural
    worker_state->query_finalizada_naturalmente = true;
    worker_state->ejecutando_query = false;
    
    // ✅ TAMBIÉN señalizar por si el thread de desalojo está esperando
    pthread_cond_signal(&worker_state->cond_desalojo);
    
    pthread_mutex_unlock(&worker_state->mutex);

    // Enviar END
    if (query_exitosa) {
        log_info(logger, "## Query %u: ✅ Finalizada exitosamente", task->query_id);
        ejecutar_END(task->query_id);
    } else {
        log_error(logger, "## Query %u: ❌ Finalizada con errores", task->query_id);
    }

    log_info(logger, "═══════════════════════════════════════════════");
}

// INICIALIZACION
void iniciar_worker(char* config_path, char* log_path, char* worker_id) {
    // Primero inicializar el logger
    iniciar_logger_worker();
    
    // Luego cargar configuración
    config = iniciar_config(config_path);
    if (config == NULL) {
        log_error(logger, "Error fatal: No se pudo cargar la configuración");
        exit(1);
    }
    
    // Verificar si existe MODE en la configuración
    if (config_has_property(config, "MODE")) {
        const char* mode = config_get_string_value(config, "MODE");
        IS_MOCK = (mode && strcmp(mode, "MOCK") == 0);
        if (IS_MOCK) {
            log_info(logger, "Modo MOCK activado - Conexiones reales deshabilitadas");
        }
    } else {
        IS_MOCK = false;
        log_info(logger, "Modo REAL activado - Conectando a módulos reales");
    }

    WORKER_ID = strdup(worker_id);
    log_info(logger, "Worker iniciado. ID: %s", WORKER_ID);
    
    // ✅ AGREGAR: Inicializar estado thread-safe
    worker_state = malloc(sizeof(t_worker_state));
    pthread_mutex_init(&worker_state->mutex, NULL);
    worker_state->ejecutando_query = false;
    worker_state->query_actual_id = 0;
    worker_state->current_pc = 0;
    worker_state->debe_desalojar = false;
    worker_state->query_path = NULL;
    
    log_info(logger, "Estado thread-safe inicializado");

    // Mostrar propiedades cargadas
    log_info(logger, "=== DEBUG: Propiedades Worker cargadas ===");
    
    char* propiedades[] = {
        "IP_MASTER", "PUERTO_MASTER", "IP_STORAGE", "PUERTO_STORAGE",
        "TAM_MEMORIA", "RETARDO_MEMORIA", "ALGORITMO_REEMPLAZO", 
        "PATH_QUERIES", "LOG_LEVEL", "MODE"
    };
    
    for (int i = 0; i < 10; i++) {
        if (config_has_property(config, propiedades[i])) {
            if (strcmp(propiedades[i], "TAM_MEMORIA") == 0 || 
                strcmp(propiedades[i], "RETARDO_MEMORIA") == 0 ||
                strcmp(propiedades[i], "PUERTO_MASTER") == 0 ||
                strcmp(propiedades[i], "PUERTO_STORAGE") == 0) {
                int valor = config_get_int_value(config, propiedades[i]);
                log_info(logger, "  %s = %d", propiedades[i], valor);
            } else {
                char* valor = config_get_string_value(config, propiedades[i]);
                log_info(logger, "  %s = %s", propiedades[i], valor ? valor : "NULL");
            }
        } else {
            log_warning(logger, "  %s = NO ENCONTRADO", propiedades[i]);
        }
    }
    log_info(logger, "=== FIN DEBUG ===");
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
    printf("Archivo de configuración solicitado: %s\n", config_path);
    
    // Obtener directorio actual
    char cwd[1024];
    if (getcwd(cwd, sizeof(cwd)) != NULL) {
        printf("Directorio actual: %s\n", cwd);
    }

    // Intentar abrir el archivo directamente primero
    FILE* archivo_encontrado = fopen(config_path, "r");
    if (archivo_encontrado != NULL) {
        printf("✓ Archivo encontrado en: %s\n", config_path);
        fclose(archivo_encontrado);
        
        t_config* nuevo_config = config_create(config_path);
        if(nuevo_config != NULL){
            printf("Configuración cargada exitosamente desde: %s\n", config_path);
            return nuevo_config;
        }
    }

    // Si no se encuentra, buscar en ubicaciones comunes
    printf("Buscando en ubicaciones alternativas...\n");
    
    char* ubicaciones[] = {
        config_path,
        "./worker1.config",
        "../worker1.config", 
        "../../worker1.config",
        "../../../worker1.config",
        "../../worker/worker1.config",
        "../../../worker/worker1.config",
        "../config/worker1.config",
        "../../config/worker1.config", 
        NULL
    };
    
    for (int i = 0; ubicaciones[i] != NULL; i++) {
        printf("  Probando: %s\n", ubicaciones[i]);
        archivo_encontrado = fopen(ubicaciones[i], "r");
        if (archivo_encontrado != NULL) {
            printf("✓ Archivo encontrado en: %s\n", ubicaciones[i]);
            fclose(archivo_encontrado);
            
            t_config* nuevo_config = config_create(ubicaciones[i]);
            if(nuevo_config != NULL){
                printf("Configuración cargada exitosamente\n");
                return nuevo_config;
            }
        }
    }
    
    fprintf(stderr, "Error: No se pudo encontrar '%s' en ninguna ubicación\n", config_path);
    return NULL;
}

void iniciar_memoria(){
    uint32_t tam_memoria = config_get_int_value(config, "TAM_MEMORIA");
    uint32_t retardo = config_get_int_value(config, "RETARDO_MEMORIA");
    const char* algoritmo = config_get_string_value(config, "ALGORITMO_REEMPLAZO");
    uint32_t tam_pagina = WORKER_BLOCK_SIZE;

    log_info(logger, "Inicializando memoria interna: %u bytes, página=%u, retardo=%u ms, algoritmo=%s", tam_memoria, tam_pagina, retardo, algoritmo);

    memory_init(tam_memoria, tam_pagina, retardo, algoritmo);
}

// Conectar y pedir block size al Storage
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
    if (IS_MOCK) {
        WORKER_BLOCK_SIZE = (uint32_t) config_get_int_value(config, "BLOCK_SIZE_MOCK");
        log_info(logger, "[MOCK] BLOCK_SIZE=%u", WORKER_BLOCK_SIZE);
        return 0;
    }

    log_info(logger, "Enviando GET_BLOCK_SIZE (100) al Storage con ID: %s", WORKER_ID);

    int cod_op = GET_BLOCK_SIZE;
    int cod_op_network = htonl(cod_op);
    
    ssize_t sent_bytes = send(socket_storage, &cod_op_network, sizeof(int), MSG_NOSIGNAL);
    log_info(logger, "Bytes enviados: %zd", sent_bytes);

    uint32_t tam_id = strlen(WORKER_ID) + 1;
    uint32_t tam_id_network = htonl(tam_id);
    
    sent_bytes = send(socket_storage, &tam_id_network, sizeof(uint32_t), MSG_NOSIGNAL);
    if (sent_bytes <= 0) {
        log_error(logger, "Error al enviar tamaño de ID al Storage");
        return -1;
    }
    
    sent_bytes = send(socket_storage, WORKER_ID, tam_id, MSG_NOSIGNAL);
    if (sent_bytes <= 0) {
        log_error(logger, "Error al enviar ID al Storage");
        return -1;
    }

    log_info(logger, "ID enviado al Storage: %s (%u bytes)", WORKER_ID, tam_id);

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

    uint32_t block_size_network;
    bytes = recv(socket_storage, &block_size_network, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes <= 0) {
        log_error(logger, "Error al recibir BLOCK_SIZE del Storage");
        return -1;
    }
    
    uint32_t block_size_recibido = ntohl(block_size_network);
    
    // VERIFICACIÓN CRÍTICA: Storage responde con el tamaño que REALMENTE usa
    log_info(logger, "BLOCK_SIZE recibido del Storage: %u bytes", block_size_recibido);
    
    // USAR EL TAMAÑO REAL - NO EL CONFIGURADO
    WORKER_BLOCK_SIZE = block_size_recibido;
    
    log_info(logger, "Handshake Storage OK. BLOCK_SIZE = %u bytes (valor REAL del Storage)", 
             WORKER_BLOCK_SIZE);

    return 0;
}

// Conectar al Master y enviar ID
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

    // Enviar HANDSHAKE_WORKER (102) al Master CON EL ID
    op_code cod_op = HANDSHAKE_WORKER;
    log_info(logger, "Enviando handshake al Master: código %d con ID: %s", cod_op, WORKER_ID);
    
    // 1. Enviar código de operación
    ssize_t bytes_sent = send(socket_master, &cod_op, sizeof(op_code), MSG_NOSIGNAL);
    
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar handshake al Master: %s", strerror(errno));
        return -1;
    }
    
    // 2. Enviar el ID del Worker como string
    uint32_t tam_id = strlen(WORKER_ID) + 1; // +1 para el NULL
    uint32_t tam_id_network = htonl(tam_id);
    
    bytes_sent = send(socket_master, &tam_id_network, sizeof(uint32_t), MSG_NOSIGNAL);
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar tamaño de ID al Master");
        return -1;
    }
    
    bytes_sent = send(socket_master, WORKER_ID, tam_id, MSG_NOSIGNAL);
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar ID al Master");
        return -1;
    }
    
    log_info(logger, "Handshake enviado al Master con ID: %s (%ld bytes)", WORKER_ID, bytes_sent);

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
        log_info(logger, "Confirmación recibida correctamente del Master");
        return 0;
    } else {
        log_error(logger, "Respuesta inesperada del Master: esperaba %d (CONFIRMATION), recibió %d", 
                 CONFIRMATION, respuesta);
        return -1;
    }
}


// Ejecutar Query
void ejecutar_query(t_query* q) {
    char fullpath[PATH_MAX];
    bool end_encontrado = false;

    // ✅ GUARDAR ESTADO EN worker_state (thread-safe)
    pthread_mutex_lock(&worker_state->mutex);
    worker_state->ejecutando_query = true;
    worker_state->query_actual_id = q->id;
    worker_state->current_pc = q->pc;
    worker_state->debe_desalojar = false;
    pthread_mutex_unlock(&worker_state->mutex);
    
    // También actualizar variables globales legacy
    query_actual_id = q->id;
    current_pc = q->pc;

    log_info(logger, "DEBUG: Estado guardado - query_actual_id=%d, current_pc=%u", 
             query_actual_id, current_pc);
    
    // DEBUG: Mostrar información
    log_info(logger, "DEBUG ejecutar_query:");
    log_info(logger, "  - Path recibido del master: '%s'", q->path);
    
    // Siempre usar el path recibido del master tal cual
    // El master ya sabe dónde están los archivos de prueba
    snprintf(fullpath, sizeof(fullpath), "%s", q->path);
    
    log_info(logger, "  - Path intentado: '%s'", fullpath);
    
    FILE* file = fopen(fullpath, "r");
    if (!file) {
        log_error(logger, "No se pudo abrir la query: %s", fullpath);
        enviar_error_a_master(q->id, "No se pudo abrir archivo de query");
        
        // Limpiar estado
        pthread_mutex_lock(&worker_state->mutex);
        worker_state->ejecutando_query = false;
        pthread_mutex_unlock(&worker_state->mutex);
        return;
    }

    char* line = NULL;
    size_t len = 0;
    uint32_t pc = q->pc;
    bool query_exitosa = true;

    enviar_notificacion_lectura_master(q->id);

    log_info(logger, "# Query %u: Iniciando ejecución desde PC=%u", q->id, pc);

    while (getline(&line, &len, file) != -1) {
        line[strcspn(line, "\n")] = '\0';
        
        if (strlen(line) == 0 || line[0] == '#') continue;
        
        log_info(logger, "## Query %u: FETCH - Program Counter: %u - %s", q->id, pc, line);
        
        if (pc >= q->pc) {
            // ✅ ACTUALIZAR current_pc EN worker_state
            pthread_mutex_lock(&worker_state->mutex);
            worker_state->current_pc = pc;
            pthread_mutex_unlock(&worker_state->mutex);
            current_pc = pc; // Legacy
            
            // ✅ VERIFICAR SEÑAL DE DESALOJO ANTES DE EJECUTAR
            pthread_mutex_lock(&worker_state->mutex);
            bool debe_desalojar = worker_state->debe_desalojar;
            pthread_mutex_unlock(&worker_state->mutex);
            
            if (debe_desalojar) {
                log_warning(logger, "⚠️ Desalojo detectado en PC=%u", pc);
                free(line);
                fclose(file);
                return; // Salir sin ejecutar más instrucciones
            }
            
            if (!ejecutar_instruccion(q->id, line, pc)) {
                log_error(logger, "## Query %u: Error crítico en instrucción, abortando ejecución", q->id);
                query_exitosa = false;
                break;
            }
            
            log_info(logger, "## Query %u: - Instrucción realizada: %s", q->id, line);

            // Actualizar PC para siguiente instrucción
            pthread_mutex_lock(&worker_state->mutex);
            worker_state->current_pc = pc + 1;
            pthread_mutex_unlock(&worker_state->mutex);
            current_pc = pc + 1; // Legacy

            // Si se ejecutó END, no seguir leyendo el archivo
            if (strcmp(line, "END") == 0) {
                end_encontrado = true;
                break;
            }
                
        }
        
        pc++;
    }

    free(line);
    fclose(file);

    if (query_exitosa) {
        log_info(logger, "## Query %u: Finalizada exitosamente.", q->id);
        // Enviar END solo si el archivo no lo contenía
        if (!end_encontrado) {
            ejecutar_END(q->id);
        }
    } else {
        log_error(logger, "## Query %u: Finalizada con errores críticos.", q->id);
        // Ya se envió el error durante la ejecución
    }
    
    // ✅ RESETEAR ESTADO AL FINALIZAR
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->query_actual_id == q->id) {
        worker_state->ejecutando_query = false;
        worker_state->query_actual_id = 0;
        worker_state->current_pc = 0;
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    // Legacy
    query_actual_id = -1;
    current_pc = 0;
}


void worker_cancelar_mensajes_pendientes(void) {
    pthread_mutex_lock(&worker_state->mutex);
    
    log_warning(logger, "═══════════════════════════════════════════════");
    log_warning(logger, "🚫 CANCELANDO TODOS LOS MENSAJES PENDIENTES AL MASTER");
    
    worker_state->cancelar_envios = true;
    
    // Cancelar cualquier buffer pendiente
    if (worker_state->buffer_pendiente) {
        log_info(logger, "Liberando buffer pendiente de %zu bytes", worker_state->buffer_size);
        free(worker_state->buffer_pendiente);
        worker_state->buffer_pendiente = NULL;
        worker_state->buffer_size = 0;
    }
    
    // También podemos limpiar buffers del socket si es necesario
    // Esto es más agresivo pero puede ser necesario
    if (socket_master > 0) {
        // Opcional: vaciar buffer de recepción del socket
        char buffer[1024];
        int bytes_disponibles;
        
        // Verificar si hay datos pendientes en el socket (no bloqueante)
        ioctl(socket_master, FIONREAD, &bytes_disponibles);
        if (bytes_disponibles > 0) {
            log_warning(logger, "Descartando %d bytes pendientes en socket Master", 
                       bytes_disponibles);
            // Leer y descartar
            recv(socket_master, buffer, 
                 (bytes_disponibles < 1024) ? bytes_disponibles : 1024, 
                 MSG_DONTWAIT);
        }
    }
    
    log_warning(logger, "✅ Cancelación de mensajes completada");
    log_warning(logger, "═══════════════════════════════════════════════");
    
    pthread_mutex_unlock(&worker_state->mutex);
}

// Placeholder: bucle para recibir mensajes del Master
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
                log_info(logger, "═══════════════════════════════════════════════");
                log_info(logger, "RECIBIDO DESALOJAR_QUERY del Master");
                
                worker_cancelar_mensajes_pendientes();

                // ✅ USAR worker_state en lugar de variables globales directas
                pthread_mutex_lock(&worker_state->mutex);

                if (!worker_state->ejecutando_query) {
                    log_warning(logger, "No hay query en ejecución para desalojar");
                    pthread_mutex_unlock(&worker_state->mutex);
                    
                    int pc_cero = 0;
                    send(socket_master, &pc_cero, sizeof(int), 0);
                    break;
                }
                
                uint32_t pc_actual = worker_state->current_pc;
                uint32_t query_id = worker_state->query_actual_id;
                
                log_info(logger, "Query actual: %u, PC actual: %u", query_id, pc_actual);
                log_info(logger, "## Query %u: Desalojada por pedido del Master", query_id);
                
                // Señalar desalojo
                worker_state->debe_desalojar = true;
                
                op_code cod_op = CONTEXTO_DESALOJO;
                send(socket_master, &cod_op, sizeof(op_code), MSG_NOSIGNAL);

                pthread_mutex_unlock(&worker_state->mutex);
                
                // ✅ ENVIAR PC AL MASTER (corregir tipo a uint32_t)
                ssize_t bytes_enviados = send(socket_master, &pc_actual, sizeof(uint32_t), 0);
                
                if (bytes_enviados <= 0) {
                    log_error(logger, "Error al enviar PC al Master: %s", strerror(errno));
                } else {
                    log_info(logger, "✓ PC enviado al Master: %u", pc_actual);
                }
                
                // Limpiar estado
                pthread_mutex_lock(&worker_state->mutex);
                worker_state->ejecutando_query = false;
                worker_state->query_actual_id = 0;
                worker_state->current_pc = 0;
                worker_state->debe_desalojar = false;
                pthread_mutex_unlock(&worker_state->mutex);
                
                // Actualizar variables globales legacy
                current_pc = 0;
                query_actual_id = -1;
                
                log_info(logger, "✅ Worker liberado y listo para nueva query");
                log_info(logger, "═══════════════════════════════════════════════");
                
                break;
            }

            default:
                log_warning(logger, "Cod_op no reconocido desde Master: %d", cod);
                break;
        }
    }
}


// Función para notificar al Master que se está realizando una lectura
void enviar_notificacion_lectura_master(uint32_t query_id) {
    log_info(logger, "Notificando lectura al Master - Query %u", query_id);
    
    t_paquete* paquete = crear_paquete(MENSAJE_LECTURA, logger);
    
    if (paquete == NULL) {
        log_error(logger, "Error al crear paquete de notificación de lectura");
        return;
    }
    
    // Agregar query_id a la notificación
    agregar_a_paquete(paquete, &query_id, sizeof(uint32_t));
    
    enviar_paquete(paquete, socket_master);
    eliminar_paquete(paquete);
    
    log_info(logger, "Notificación de lectura enviada al Master - Query %u", query_id);
}

void enviar_finalizacion_exitosa_master(uint32_t query_id) {
    log_info(logger, "Enviando finalización exitosa al Master - Query %u", query_id);
    
    t_paquete* paquete = crear_paquete(QUERY_FINALIZADA, logger);
    
    if (paquete == NULL) {
        log_error(logger, "Error al crear paquete de finalización");
        return;
    }
    
    // Agregar mensaje de éxito
    char* mensaje = "Query ejecutada correctamente";
    agregar_a_paquete(paquete, mensaje, strlen(mensaje) + 1);
    
    enviar_paquete(paquete, socket_master);
    eliminar_paquete(paquete);
    
    log_info(logger, "Finalización exitosa enviada al Master - Query %u", query_id);
}

// Función para enviar errores al Master
void enviar_error_a_master(uint32_t query_id, const char* mensaje_error) {
    log_error(logger, "Enviando error al Master - Query %u: %s", query_id, mensaje_error);
    
    t_paquete* paquete = crear_paquete(ERROR_EJECUCION, logger);
    
    if (paquete == NULL) {
        log_error(logger, "Error al crear paquete de error");
        return;
    }
    
    // Agregar mensaje de error
    agregar_a_paquete(paquete, (void*)mensaje_error, strlen(mensaje_error) + 1);
    
    enviar_paquete(paquete, socket_master);
    eliminar_paquete(paquete);
    
    log_info(logger, "Error enviado al Master - Query %u", query_id);
}

// Cleanup
void finalizar_worker(void) {
    if (socket_master != -1) liberar_conexion(socket_master);
    if (socket_storage != -1) liberar_conexion(socket_storage);

    memory_destroy();
    
    // ✅ AGREGAR: Destruir worker_state
    if (worker_state) {
        pthread_mutex_destroy(&worker_state->mutex);
        if (worker_state->query_path) {
            free(worker_state->query_path);
        }
        free(worker_state);
        worker_state = NULL;
    }

    if (config) config_destroy(config);
    if (logger) log_destroy(logger);
    if (WORKER_ID) free(WORKER_ID);    
}

bool recibir_respuesta_storage_simple_interruptible(t_log* logger, int socket) {
    pthread_mutex_lock(&worker_state->mutex);
    
    // Verificar si hay desalojo antes de bloquearnos
    if (worker_state->debe_desalojar || worker_state->cancelar_envios) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "Recepción cancelada por desalojo");
        return false;
    }
    
    // Marcar que estamos a punto de bloquearnos en recv()
    worker_state->esperando_respuesta_storage = true;
    worker_state->respuesta_storage_lista = false;
    
    pthread_mutex_unlock(&worker_state->mutex);
    
    int respuesta_network;
    
    // ESPERAR RESPUESTA CON POSIBILIDAD DE INTERRUPCIÓN
    while (1) {
        pthread_mutex_lock(&worker_state->mutex);
        
        // Verificar desalojo ANTES de recv()
        if (worker_state->debe_desalojar || worker_state->cancelar_envios) {
            worker_state->esperando_respuesta_storage = false;
            pthread_mutex_unlock(&worker_state->mutex);
            log_warning(logger, "Recepción interrumpida por desalojo");
            return false;
        }
        
        // Intentar recibir SIN BLOQUEAR primero
        pthread_mutex_unlock(&worker_state->mutex);
        
        ssize_t bytes_recv = recv(socket, &respuesta_network, sizeof(int), MSG_DONTWAIT);
        
        if (bytes_recv > 0) {
            // ¡Tenemos respuesta!
            pthread_mutex_lock(&worker_state->mutex);
            worker_state->esperando_respuesta_storage = false;
            pthread_mutex_unlock(&worker_state->mutex);
            
            break;
        } else if (bytes_recv == 0) {
            // Conexión cerrada
            pthread_mutex_lock(&worker_state->mutex);
            worker_state->esperando_respuesta_storage = false;
            pthread_mutex_unlock(&worker_state->mutex);
            
            log_error(logger, "Conexión con Storage cerrada");
            return false;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            // No hay datos disponibles - esperar breve y verificar desalojo
            usleep(1000); // 1ms para no saturar CPU
            
            pthread_mutex_lock(&worker_state->mutex);
            if (worker_state->respuesta_storage_lista) {
                // ¡El hilo de desalojo nos despertó!
                worker_state->esperando_respuesta_storage = false;
                worker_state->respuesta_storage_lista = false;
                pthread_mutex_unlock(&worker_state->mutex);
                log_warning(logger, "Recepción desbloqueada por desalojo");
                return false;
            }
            pthread_mutex_unlock(&worker_state->mutex);
            
            continue;
        } else {
            // Error real
            pthread_mutex_lock(&worker_state->mutex);
            worker_state->esperando_respuesta_storage = false;
            pthread_mutex_unlock(&worker_state->mutex);
            
            log_error(logger, "Error en recv(): %s", strerror(errno));
            return false;
        }
    }
    
    // Procesar respuesta normal
    int respuesta = ntohl(respuesta_network);
    
    if (respuesta == OP_OK || respuesta == 209) {
        log_info(logger, "Operación exitosa en Storage");
        return true;
    } else if (respuesta == OP_ERROR || respuesta == 210) {
        log_error(logger, "Operación falló en Storage");
        return false;
    } else {
        log_error(logger, "Código de respuesta desconocido: %d", respuesta);
        return false;
    }
}

t_buffer* recibir_pagina_storage_interruptible(t_log* logger, int socket) {
    // Verificación inicial
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "⚠️ Recepción cancelada por desalojo");
        return NULL;
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    // 1. Recibir código de operación
    int cod_op_network;
    recv_result_t result = recv_con_verificacion_desalojo(socket, &cod_op_network, sizeof(int));
    
    if (result == RECV_INTERRUPTED) {
        return NULL; // Desalojo - salir limpiamente
    } else if (result != RECV_SUCCESS) {
        log_error(logger, "Error al recibir código OP del Storage");
        return NULL;
    }
    
    int cod_op = ntohl(cod_op_network);
    log_info(logger, "Storage respondió con código: %d", cod_op);
    
    if (cod_op == OP_ERROR) {
        log_warning(logger, "Storage respondió con error");
        return NULL;
    }
    
    // 2. Recibir tamaño
    uint32_t size_network;
    result = recv_con_verificacion_desalojo(socket, &size_network, sizeof(uint32_t));
    
    if (result == RECV_INTERRUPTED) {
        return NULL;
    } else if (result != RECV_SUCCESS) {
        log_error(logger, "Error al recibir tamaño del buffer");
        return NULL;
    }
    
    uint32_t size = ntohl(size_network);
    log_info(logger, "Tamaño de página: %u bytes", size);
    
    if (size == 0 || size > 1000000) {
        log_error(logger, "Tamaño inválido: %u bytes", size);
        return NULL;
    }
    
    // 3. Recibir datos
    t_buffer* buffer = malloc(sizeof(t_buffer));
    if (!buffer) return NULL;
    
    buffer->size = size;
    buffer->stream = malloc(size);
    if (!buffer->stream) {
        free(buffer);
        return NULL;
    }
    
    // Recibir en chunks para verificar desalojo
    uint32_t bytes_recibidos = 0;
    while (bytes_recibidos < size) {
        // Verificar desalojo antes de cada chunk
        pthread_mutex_lock(&worker_state->mutex);
        if (worker_state->debe_desalojar) {
            pthread_mutex_unlock(&worker_state->mutex);
            log_warning(logger, "⚠️ Recepción de datos interrumpida por desalojo");
            free(buffer->stream);
            free(buffer);
            return NULL;
        }
        pthread_mutex_unlock(&worker_state->mutex);
        
        uint32_t bytes_restantes = size - bytes_recibidos;
        uint32_t chunk_size = (bytes_restantes > 4096) ? 4096 : bytes_restantes;
        
        result = recv_con_verificacion_desalojo(socket, 
                                                (char*)buffer->stream + bytes_recibidos, 
                                                chunk_size);
        
        if (result == RECV_INTERRUPTED) {
            free(buffer->stream);
            free(buffer);
            return NULL;
        } else if (result != RECV_SUCCESS) {
            log_error(logger, "Error al recibir chunk de datos");
            free(buffer->stream);
            free(buffer);
            return NULL;
        }
        
        bytes_recibidos += chunk_size;
    }
    
    log_info(logger, "Página recibida exitosamente: %u bytes", size);
    return buffer;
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
    
    int cod_op = ntohl(cod_op_network);
    log_info(logger, "Storage respondió con código: %d", cod_op);
    
    if (cod_op == OP_ERROR) {
        log_warning(logger, "Storage respondió con error - operación no realizada");
        return NULL;
    }
    
    if (cod_op != OP_OK) {
        log_error(logger, "Código OP inesperado del Storage: %d (esperaba %d)", 
                 cod_op, OP_OK);
        return NULL;
    }
    
    // Recibir tamaño del buffer
    uint32_t size_network;
    bytes_recv = recv(socket, &size_network, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv <= 0) {
        log_error(logger, "Error al recibir tamaño del buffer");
        return NULL;
    }
    
    uint32_t size = ntohl(size_network);
    log_info(logger, "Tamaño de página recibida: %u bytes", size);

    uint32_t expected_size = WORKER_BLOCK_SIZE;
    if (expected_size == 0) {
        log_error(logger, "WORKER_BLOCK_SIZE es 0; no se puede validar tamaño de página");
        return NULL;
    }

    if (size != expected_size) {
        log_warning(logger,
                    "Tamaño inesperado de página: recibido=%u, esperado=%u. Se ajusta a %u y se descartan excedentes si los hay.",
                    size, expected_size, expected_size);
    }
    
    if (size == 0) {
        log_warning(logger, "Storage devolvió tamaño 0 - página vacía");
        t_buffer* buffer = malloc(sizeof(t_buffer));
        buffer->size = 0;
        buffer->stream = NULL;
        return buffer;
    }
    
    if (size > 1000000) {
        log_error(logger, "Tamaño de página excesivo: %u bytes", size);
        return NULL;
    }
    
    // Recibir datos
    t_buffer* buffer = malloc(sizeof(t_buffer));
    if (!buffer) {
        log_error(logger, "Error al allocar buffer");
        return NULL;
    }
    
    buffer->size = expected_size;
    buffer->stream = malloc(expected_size);
    
    if (!buffer->stream) {
        log_error(logger, "Error al allocar stream del buffer");
        free(buffer);
        return NULL;
    }
    
    uint32_t bytes_a_copiar = (size < expected_size) ? size : expected_size;

    // Recibir exactamente los bytes que vamos a copiar al marco
    bytes_recv = recv(socket, buffer->stream, bytes_a_copiar, MSG_WAITALL);
    if (bytes_recv != (ssize_t)bytes_a_copiar) {
        log_error(logger, "Error al recibir datos: %zd bytes de %u", bytes_recv, bytes_a_copiar);
        free(buffer->stream);
        free(buffer);
        return NULL;
    }

    // Si el Storage mandó menos de lo esperado, rellenar con ceros
    if (bytes_a_copiar < expected_size) {
        memset((char*)buffer->stream + bytes_a_copiar, 0, expected_size - bytes_a_copiar);
    }

    // Si el Storage declaró más bytes de los esperados, descartar excedentes sin bloquear
    if (size > expected_size) {
        uint32_t restantes = size - expected_size;
        char descartes[1024];
        int intentos = 0;

        while (restantes > 0 && intentos < 50) {
            ssize_t leidos = recv(socket, descartes,
                                  (restantes < sizeof(descartes)) ? restantes : sizeof(descartes),
                                  MSG_DONTWAIT);

            if (leidos > 0) {
                restantes -= (uint32_t)leidos;
                continue;
            }

            if (leidos == -1 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                usleep(1000);
                intentos++;
                continue;
            }

            break;
        }

        if (restantes > 0) {
            log_warning(logger, "Quedaron %u bytes sin descartar (posible desincronización). Intentando limpieza no bloqueante.", restantes);
            limpiar_buffer_completo(socket);
        }
    }

    log_info(logger, "Página recibida exitosamente: %u bytes (copiados=%u, esperado=%u)", size, bytes_a_copiar, expected_size);
    return buffer;
}
