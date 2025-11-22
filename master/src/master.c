#include "master.h"
#include <cliente.h>
#include <server.h>

// VARIABLES GLOBALES
t_log* logger = NULL;
t_config_master* config_global = NULL;
t_list* lista_queries_ready = NULL;
t_list* lista_workers = NULL;
t_queue* cola_queries_ready = NULL;
int contador_query_id = 0;
int contador_worker_id = 0;
pthread_mutex_t mutex_queries;
pthread_mutex_t mutex_workers;
pthread_mutex_t mutex_planificacion;
pthread_t hilo_aging;
bool sistema_activo = true;

// FUNCIONES AUXILIARES
void* proceso_aging(void* args) {
    (void)args;  // no usado
    log_info(logger, "Proceso de aging iniciado");
    
    while (sistema_activo) {
        usleep(config_global->tiempo_aging * 1000); // Convertir ms a microsegundos
        
        pthread_mutex_lock(&mutex_queries);

        bool hubo_cambios = false;
        int cantidad_queries_ready = 0;
        
        // Incrementar ciclos y aplicar aging a queries en READY
        for (int i = 0; i < list_size(lista_queries_ready); i++) {
            t_query* query = list_get(lista_queries_ready, i);
            
            if (query->estado == QUERY_READY) {
                cantidad_queries_ready++;
                
                // Incrementar contador de ciclos
                query->ciclos_en_ready++;
                
                // Solo aplicar aging si tiene prioridad > 0
                if (query->prioridad > 0) {
                    // Aplicar aging cada ciclo (reducir en 1)
                    if (query->ciclos_en_ready >= 1) {
                        int prioridad_anterior = query->prioridad;
                        int nueva_prioridad = query->prioridad - 1;
                        
                        if (nueva_prioridad < 0) {
                            nueva_prioridad = 0;  // No puede ser menor que 0
                        }
                        
                        actualizar_prioridad_query(query, nueva_prioridad);
                        query->ciclos_en_ready = 0; // Reiniciar contador
                        
                        hubo_cambios = true;
                        
                        log_info(logger, "┌────────────────────────────────────────┐");
                        log_info(logger, "│         AGING APLICADO                 │");
                        log_info(logger, "├────────────────────────────────────────┤");
                        log_info(logger, "│ Query ID:  %-27d │", query->query_id);
                        log_info(logger, "│ Prioridad: %d -> %-21d │", prioridad_anterior, nueva_prioridad);
                        log_info(logger, "└────────────────────────────────────────┘");
                    }
                } else {
                    log_debug(logger, "Query %d ya tiene prioridad 0 (máxima)", query->query_id);
                }
            }
        }
        
        pthread_mutex_unlock(&mutex_queries);
        
        // Replanificar solo si hubo cambios de prioridad
        if (hubo_cambios) {
            log_info(logger, "Aging: Replanificando por cambios de prioridad...");
            planificar_siguiente_query();
        } else if (cantidad_queries_ready > 0) {
            log_debug(logger, "Aging: %d queries en READY pero sin cambios de prioridad", 
                     cantidad_queries_ready);
        }
    }
    
    log_info(logger, "Proceso de aging finalizado");
    return NULL;
}

t_query* obtener_query_mayor_prioridad(void) {
    if (list_is_empty(lista_queries_ready)) {
        return NULL;
    }
    
    t_query* query_mayor = NULL;
    int index_mayor = -1;
    int mayor_prioridad = 999999;
   
    // Buscar la query con MENOR número (mayor prioridad)
    // En caso de empate, se toma la primera (orden de llegada)
    for (int i = 0; i < list_size(lista_queries_ready); i++) {
        t_query* query = list_get(lista_queries_ready, i);
        
        if (query->estado == QUERY_READY && query->prioridad < mayor_prioridad) {
            mayor_prioridad = query->prioridad;
            query_mayor = query;
            index_mayor = i;
        }
    }
    
    if (query_mayor != NULL && index_mayor != -1) {
        list_remove(lista_queries_ready, index_mayor);
    }
    
    return query_mayor;
}

void actualizar_prioridad_query(t_query* query, int nueva_prioridad) {
    int prioridad_anterior = query->prioridad;
    query->prioridad = nueva_prioridad;
    
    logging_cambio_prioridad(query->query_id, prioridad_anterior, nueva_prioridad);
}

void enviar_query_a_worker(t_query* query, t_worker* worker) {
    enviar_query_a_ejecutar(worker, query);
    
    mover_query_a_exec(query, worker->worker_id);
    worker->ocupado = true;
    worker->query_actual = query->query_id;
    
    logging_envio_query(query, worker->worker_id);
}

void desalojar_query_de_worker(t_worker* worker, const char* motivo) {
    if (!worker->ocupado || worker->query_actual == -1) {
        log_warning(logger, "Worker %d no tiene query para desalojar", worker->worker_id);
        return;
    }
    
    log_info(logger, "Iniciando desalojo de Query %d del Worker %d - Motivo: %s", 
             worker->query_actual, worker->worker_id, motivo);
    
    // 1. Solicitar desalojo al Worker    
    solicitar_desalojo_worker(worker);

    // 2. Recibir Program Counter (PC) del Worker
    int pc = recibir_contexto_desalojo(worker);
    
    pthread_mutex_lock(&mutex_queries);
    t_query* query = buscar_query_por_id(worker->query_actual);
    
    if (query != NULL) {
        // 3. Actualizar estado de la query
        query->pc = pc;  // Guardar PC para reanudar desde aquí
        query->estado = QUERY_READY;
        query->worker_asignado = -1;
        query->ciclos_en_ready = 0;  // Reiniciar contador de aging
        
        // 4. Volver a agregar a la lista READY
        list_add(lista_queries_ready, query);
        
        log_info(logger, "Query %d desalojada y vuelta a READY (PC=%d)", query->query_id, pc);
        logging_desalojo_query(query, worker->worker_id, motivo);
    } else {
        log_error(logger, "No se encontró Query %d para desalojar", worker->query_actual);
    }
    
    pthread_mutex_unlock(&mutex_queries);
    
    // 5. Liberar el Worker
    worker->ocupado = false;
    worker->query_actual = -1;
}


// INICIALIZACION Y CLEANUP
t_config_master* cargar_configuracion_master(char* path_config) {
    
    // Primero intentar con la ruta tal cual
    FILE* test_file = fopen(path_config, "r");
    if (test_file != NULL) {
        fclose(test_file);
        printf("Archivo encontrado en: %s\n", path_config);
    } else {
        // Si no se encuentra, intentar en el directorio padre
        char path_alternativo[1024];
        snprintf(path_alternativo, sizeof(path_alternativo), "../%s", path_config);
        
        test_file = fopen(path_alternativo, "r");
        if (test_file != NULL) {
            fclose(test_file);
            printf("Archivo encontrado en: %s\n", path_alternativo);
            // Usar la ruta alternativa
            path_config = path_alternativo;
        } else {
            fprintf(stderr, "Error: No se puede encontrar el archivo '%s'\n", path_config);
            fprintf(stderr, "También se buscó en: %s\n", path_alternativo);
            return NULL;
        }
    }
    
    t_config* config = config_create(path_config);
    
    if (config == NULL) {
        fprintf(stderr, "Error: No se pudo abrir el archivo de configuración: %s\n", path_config);
        return NULL;
    }

    printf("Archivo de configuración cargado exitosamente: %s\n", path_config);
    
    t_config_master* config_master = malloc(sizeof(t_config_master));
    
    // Validar y cargar PUERTO_ESCUCHA
    if (!config_has_property(config, "PUERTO_ESCUCHA")) {
        fprintf(stderr, "Error: Falta la propiedad PUERTO_ESCUCHA en el archivo de configuración\n");
        free(config_master);
        config_destroy(config);
        return NULL;
    }
    config_master->puerto_escucha = config_get_int_value(config, "PUERTO_ESCUCHA");

    printf("PUERTO_ESCUCHA: %d\n", config_master->puerto_escucha);
    
    // Validar y cargar ALGORITMO_PLANIFICACION
    if (!config_has_property(config, "ALGORITMO_PLANIFICACION")) {
        fprintf(stderr, "Error: Falta la propiedad ALGORITMO_PLANIFICACION en el archivo de configuración\n");
        free(config_master);
        config_destroy(config);
        return NULL;
    }
    config_master->algoritmo_planificacion = strdup(config_get_string_value(config, "ALGORITMO_PLANIFICACION"));
    
    // Validar y cargar TIEMPO_AGING
    if (!config_has_property(config, "TIEMPO_AGING")) {
        fprintf(stderr, "Error: Falta la propiedad TIEMPO_AGING en el archivo de configuración\n");
        free(config_master->algoritmo_planificacion);
        free(config_master);
        config_destroy(config);
        return NULL;
    }
    config_master->tiempo_aging = config_get_int_value(config, "TIEMPO_AGING");

    printf("TIEMPO_AGING: %d ms\n", config_master->tiempo_aging);
    
    // Validar y cargar LOG_LEVEL
    if (!config_has_property(config, "LOG_LEVEL")) {
        fprintf(stderr, "Error: Falta la propiedad LOG_LEVEL en el archivo de configuración\n");
        free(config_master->algoritmo_planificacion);
        free(config_master);
        config_destroy(config);
        return NULL;
    }
    config_master->log_level = strdup(config_get_string_value(config, "LOG_LEVEL"));

    printf("LOG_LEVEL: %s\n", config_master->log_level);
    
    config_destroy(config);
    return config_master;
}

void destruir_config_master(t_config_master* config) {
    if (config != NULL) {
        if (config->algoritmo_planificacion != NULL) {
            free(config->algoritmo_planificacion);
        }
        if (config->log_level != NULL) {
            free(config->log_level);
        }
        free(config);
    }
}

void inicializar_estructuras_master(void) {
    lista_queries_ready = list_create();
    lista_workers = list_create();
    cola_queries_ready = queue_create();
    
    pthread_mutex_init(&mutex_queries, NULL);
    pthread_mutex_init(&mutex_workers, NULL);
    pthread_mutex_init(&mutex_planificacion, NULL);
    
    log_info(logger, "Estructuras del Master inicializadas");
}

void destruir_estructuras_master(void) {
    pthread_mutex_lock(&mutex_queries);
    if (lista_queries_ready != NULL) {
        list_destroy_and_destroy_elements(lista_queries_ready, (void*)eliminar_query);
    }
    if (cola_queries_ready != NULL) {
        queue_destroy(cola_queries_ready);
    }
    pthread_mutex_unlock(&mutex_queries);
    
    pthread_mutex_lock(&mutex_workers);
    if (lista_workers != NULL) {
        list_destroy_and_destroy_elements(lista_workers, (void*)eliminar_worker);
    }
    pthread_mutex_unlock(&mutex_workers);
    
    pthread_mutex_destroy(&mutex_queries);
    pthread_mutex_destroy(&mutex_workers);
    pthread_mutex_destroy(&mutex_planificacion);
    
    log_info(logger, "Estructuras del Master destruidas");
}

void iniciar_servidor_master(void) {
    int socket_servidor = iniciar_servidor(logger, config_global->puerto_escucha);
    
    if (socket_servidor == -1) {
        log_error(logger, "Error al iniciar el servidor Master");
        return;
    }
    
    log_info(logger, "Servidor Master iniciado en puerto %d", config_global->puerto_escucha);
    log_info(logger, "Esperando conexiones de Query Control y Workers...");
    
    while (sistema_activo) {
        int socket_cliente = esperar_cliente(logger, socket_servidor);
        
        if (socket_cliente == -1) {
            log_error(logger, "Error al aceptar cliente");
            continue;
        }
        
        // Recibir handshake para identificar tipo de módulo
        op_code cod_op;
        ssize_t bytes = recv(socket_cliente, &cod_op, sizeof(op_code), MSG_WAITALL);
        
        if (bytes <= 0) {
            log_warning(logger, "Cliente se desconectó antes del handshake");
            close(socket_cliente);
            continue;
        }
        
        // Crear argumentos para el hilo
        t_args_hilo* args = malloc(sizeof(t_args_hilo));
        args->socket_cliente = socket_cliente;
        
        pthread_t hilo_cliente;
        const char* nombre_modulo = "Desconocido";
        
        switch (cod_op) {
            case QUERY_CONTROL:
                nombre_modulo = "Query Control";
                log_info(logger, "## Se conecta el Query Control - Socket: %d", socket_cliente);
                args->tipo_modulo = MASTER;  // Identificador genérico
                pthread_create(&hilo_cliente, NULL, atender_query_control, args);
                pthread_detach(hilo_cliente);
                break;
                
            case WORKER:
                nombre_modulo = "Worker";
                log_info(logger, "## Se conecta un Worker - Socket: %d", socket_cliente);
                args->tipo_modulo = WORKER;
                pthread_create(&hilo_cliente, NULL, atender_worker, args);
                pthread_detach(hilo_cliente);
                break;

            case HANDSHAKE_WORKER:  // Código 102 - Handshake específico
                nombre_modulo = "Worker";
                log_info(logger, "## Se conecta un Worker (HANDSHAKE_WORKER=102) - Socket: %d", socket_cliente);
                args->tipo_modulo = WORKER;
                pthread_create(&hilo_cliente, NULL, atender_worker, args);
                pthread_detach(hilo_cliente);
                break;
                
            default:
                log_warning(logger, "Tipo de módulo no reconocido: %d", cod_op);
                close(socket_cliente);
                free(args);
                break;
        }

        // Log adicional mostrando cantidad actual de módulos conectados
        if (cod_op == QUERY_CONTROL || cod_op == WORKER || cod_op == HANDSHAKE_WORKER) {
            pthread_mutex_lock(&mutex_workers);
            int cantidad_workers = list_size(lista_workers);
            pthread_mutex_unlock(&mutex_workers);
            
            log_info(logger, "## %s conectado - Cantidad de Workers: %d", 
                     nombre_modulo, cantidad_workers);
        }
    }
    
    close(socket_servidor);
}


// QUERY
void* atender_query_control(void* args) {
    t_args_hilo* argumentos = (t_args_hilo*)args;
    int socket_qc = argumentos->socket_cliente;
    free(argumentos);
    
    log_info(logger, "=== INICIANDO ATENCIÓN QUERY CONTROL ===");
    
    // BUCLE PARA RECIBIR MÚLTIPLES QUERIES
    while (sistema_activo) {
        char* path_query = NULL;
        int prioridad = 0;

        // Recibir solicitud de Query Control
        recibir_solicitud_query_control(socket_qc, &path_query, &prioridad);
        
        if (path_query == NULL) {
            log_warning(logger, "Query Control cerró la conexión");
            break;
        }

        log_info(logger, "Query recibida - Path: %s, Prioridad: %d", path_query, prioridad);
        
        // Crear nueva query
        pthread_mutex_lock(&mutex_queries);
        t_query* nueva_query = crear_query(path_query, prioridad, socket_qc);
        pthread_mutex_unlock(&mutex_queries);
        
        free(path_query);
        
        if (nueva_query == NULL) {
            log_error(logger, "Error al crear query");
            continue;
        }
        
        log_info(logger, "Query creada - ID: %d", nueva_query->query_id);

        // Log de conexión
        logging_conexion_query_control(nueva_query);
        
        // Agregar a ready y planificar
        agregar_query_a_ready(nueva_query);
        log_info(logger, "Query %d agregada a lista READY", nueva_query->query_id);

        // Planificar inmediatamente
        log_info(logger, "Iniciando planificación para Query %d", nueva_query->query_id);
        planificar_siguiente_query();

        // ESPERAR A QUE LA QUERY TERMINE
        while (true) {
            pthread_mutex_lock(&mutex_queries);
            t_query* query_actual = buscar_query_por_id(nueva_query->query_id);
            
            if (query_actual == NULL || query_actual->estado == QUERY_EXIT) {
                pthread_mutex_unlock(&mutex_queries);
                log_info(logger, "Query %d finalizada", nueva_query->query_id);
                break;
            }
            pthread_mutex_unlock(&mutex_queries);
            usleep(100000); // 100ms
        }
        
        log_info(logger, "=== Query %d completada - Esperando siguiente query ===", 
                 nueva_query->query_id);
    }
    
    log_info(logger, "=== FIN ATENCIÓN QUERY CONTROL ===");
    close(socket_qc);
    return NULL;
}

void* atender_worker(void* args) {
    t_args_hilo* argumentos = (t_args_hilo*)args;
    int socket_worker = argumentos->socket_cliente;
    free(argumentos);
    
    // Recibir el ID del worker después del handshake
    char* worker_id = NULL;
    
    // Recibir tamaño del ID
    uint32_t tam_id_network;
    ssize_t bytes_recv = recv(socket_worker, &tam_id_network, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv > 0) {
        uint32_t tam_id = ntohl(tam_id_network);
        
        if (tam_id > 0 && tam_id < 1024) { // Límite razonable
            worker_id = malloc(tam_id);
            bytes_recv = recv(socket_worker, worker_id, tam_id, MSG_WAITALL);
            
            if (bytes_recv > 0) {
                // Asegurar terminación NULL
                if (worker_id[tam_id - 1] != '\0') {
                    char* temp = realloc(worker_id, tam_id + 1);
                    if (temp) {
                        worker_id = temp;
                        worker_id[tam_id] = '\0';
                    }
                }
                log_info(logger, "Worker identificado con ID: %s", worker_id);
            } else {
                free(worker_id);
                worker_id = NULL;
            }
        }
    }
    
    // Si no se recibió ID, usar uno por defecto basado en contador
    if (worker_id == NULL) {
        worker_id = malloc(16);
        snprintf(worker_id, 16, "%d", contador_worker_id);
        log_info(logger, "No se recibió ID, usando ID por defecto: %s", worker_id);
    }

    // Enviar confirmación al worker
    op_code cod_op_confirmacion = CONFIRMATION;
    if (send(socket_worker, &cod_op_confirmacion, sizeof(op_code), MSG_NOSIGNAL) <= 0) {
        log_warning(logger, "Error al enviar confirmación al Worker");
        close(socket_worker);
        free(worker_id);
        return NULL;
    }
    
    log_info(logger, "Confirmación enviada al Worker (CONFIRMATION=103)");

    // Crear worker CON EL ID RECIBIDO
    pthread_mutex_lock(&mutex_workers);
    t_worker* worker = crear_worker(socket_worker);
    
    // Asignar el ID recibido (convertir a número si es posible)
    if (worker_id != NULL) {
        // Intentar convertir el string a número para el worker_id interno
        int id_numerico = atoi(worker_id);
        if (id_numerico > 0) {
            worker->worker_id = id_numerico;
            // Actualizar contador si es necesario
            if (id_numerico >= contador_worker_id) {
                contador_worker_id = id_numerico + 1;
            }
        }
        log_info(logger, "Worker %d asociado con ID recibido: %s", worker->worker_id, worker_id);
        free(worker_id);
    }

    agregar_worker(worker);
    pthread_mutex_unlock(&mutex_workers);
    
    // Log de conexión
    logging_conexion_worker(worker);
    
    // Intentar planificar siguiente query
    planificar_siguiente_query();
    
    // Procesar mensajes del worker
    procesar_mensajes_worker(worker);
    
    // Worker desconectado
    pthread_mutex_lock(&mutex_workers);
    int query_id = worker->query_actual;
    logging_desconexion_worker(worker, query_id);
    
    // Si tenía una query asignada, finalizarla con error
    if (query_id != -1) {
        pthread_mutex_lock(&mutex_queries);
        t_query* query = buscar_query_por_id(query_id);
        if (query != NULL) {
            finalizar_query(query, "Worker desconectado");
        }
        pthread_mutex_unlock(&mutex_queries);
    }
    
    eliminar_worker(worker);
    pthread_mutex_unlock(&mutex_workers);
    
    return NULL;
}

t_query* crear_query(char* path_query, int prioridad, int socket_qc) {
    t_query* query = malloc(sizeof(t_query));
    
    query->query_id = contador_query_id++;
    query->prioridad = prioridad;
    query->prioridad_original = prioridad;
    query->path_query = strdup(path_query);
    query->socket_query_control = socket_qc;
    query->worker_asignado = -1;
    query->estado = QUERY_READY;
    query->pc = 0;
    query->ciclos_en_ready = 0; // Inicializar contador de ciclos
    query->cancelada = false;
    
    return query;
}

void agregar_query_a_ready(t_query* query) {
    pthread_mutex_lock(&mutex_queries);
    query->ciclos_en_ready = 0; // Reiniciar al agregar
    list_add(lista_queries_ready, query);
    pthread_mutex_unlock(&mutex_queries);
}

void mover_query_a_exec(t_query* query, int worker_id) {
    query->estado = QUERY_EXEC;
    query->worker_asignado = worker_id;
    query->ciclos_en_ready = 0;  // Reiniciar al pasar a EXEC
    
    log_info(logger, "Query %d: READY → EXEC (Worker %d asignado)", query->query_id, worker_id);
}

void planificar_siguiente_query(void) {
    pthread_mutex_lock(&mutex_planificacion);
    pthread_mutex_lock(&mutex_queries);
    pthread_mutex_lock(&mutex_workers);

    // Log solo en DEBUG para evitar spam
    if (list_size(lista_queries_ready) > 0 || list_size(lista_workers) > 0) {
        log_debug(logger, "=== INICIANDO PLANIFICACIÓN ===");
        log_debug(logger, "Queries en READY: %d", list_size(lista_queries_ready));
        log_debug(logger, "Workers totales: %d", list_size(lista_workers));
        
        int workers_libres = 0;
        int workers_ocupados = 0;
        for (int i = 0; i < list_size(lista_workers); i++) {
            t_worker* w = list_get(lista_workers, i);
            if (w->ocupado) workers_ocupados++;
            else workers_libres++;
        }
        log_debug(logger, "Workers libres: %d, ocupados: %d", workers_libres, workers_ocupados);
    }

    if (list_is_empty(lista_queries_ready)) {
        log_debug(logger, "No hay queries en READY para planificar");
        pthread_mutex_unlock(&mutex_workers);
        pthread_mutex_unlock(&mutex_queries);
        pthread_mutex_unlock(&mutex_planificacion);
        return;
    }
    
    t_worker* worker_seleccionado = NULL;
    t_query* query_seleccionada = NULL;
    
    // Algoritmo FIFO
    if (strcmp(config_global->algoritmo_planificacion, "FIFO") == 0) {
        log_info(logger, "Usando algoritmo FIFO");
        // 1. Buscar worker libre
        worker_seleccionado = obtener_worker_libre();
        if (worker_seleccionado != NULL && !list_is_empty(lista_queries_ready)) {
            // 2. Tomar la primera query de la cola (orden de llegada)
            query_seleccionada = list_get(lista_queries_ready, 0);
            list_remove(lista_queries_ready, 0);
            log_info(logger, "FIFO: Query %d asignada a Worker %d (libre)", query_seleccionada->query_id, worker_seleccionado->worker_id);
        } else {
            log_info(logger, "FIFO: No hay workers libres - Query permanece en READY");
        }
    } 
    // Algoritmo Prioridades con Desalojo y Aging
    else if (strcmp(config_global->algoritmo_planificacion, "PRIORIDADES") == 0) {
        log_info(logger, "Usando algoritmo PRIORIDADES");
        
        // 1. Obtener query con mayor prioridad (menor número)
        query_seleccionada = obtener_query_mayor_prioridad();
        
        if (query_seleccionada == NULL) {
            log_warning(logger, "No se pudo seleccionar query con prioridad");
            pthread_mutex_unlock(&mutex_workers);
            pthread_mutex_unlock(&mutex_queries);
            pthread_mutex_unlock(&mutex_planificacion);
            return;
        }
        
        log_info(logger, "Query %d seleccionada (prioridad: %d)", 
                 query_seleccionada->query_id, query_seleccionada->prioridad);
        
        // 2. Buscar worker libre primero
        worker_seleccionado = obtener_worker_libre();
        
        if (worker_seleccionado != NULL) {
            log_info(logger, "PRIORIDADES: Worker %d está libre", worker_seleccionado->worker_id);
        } else {
            // 3. No hay workers libres - Buscar worker con query de MENOR prioridad
            log_info(logger, "PRIORIDADES: No hay workers libres - Evaluando desalojo...");
            
            t_worker* worker_menor_prioridad = obtener_worker_con_menor_prioridad();
            
            if (worker_menor_prioridad != NULL) {
                t_query* query_actual = buscar_query_por_id(worker_menor_prioridad->query_actual);
                
                if (query_actual != NULL) {
                    log_info(logger, "Worker %d ejecuta Query %d (prioridad: %d)", 
                             worker_menor_prioridad->worker_id, 
                             query_actual->query_id, 
                             query_actual->prioridad);
                    
                    // 4. Comparar prioridades (menor número = mayor prioridad)
                    if (query_seleccionada->prioridad < query_actual->prioridad) {
                        // La nueva query tiene MAYOR prioridad → DESALOJAR
                        log_info(logger, "DESALOJO: Query %d (prio %d) desaloja a Query %d (prio %d)", 
                                 query_seleccionada->query_id, query_seleccionada->prioridad,
                                 query_actual->query_id, query_actual->prioridad);
                        
                        desalojar_query_de_worker(worker_menor_prioridad, "PRIORIDAD");
                        worker_seleccionado = worker_menor_prioridad;
                    } else {
                        // La nueva query tiene MENOR o IGUAL prioridad → NO desalojar
                        log_info(logger, "NO DESALOJO: Query %d (prio %d) NO desaloja a Query %d (prio %d)", 
                                 query_seleccionada->query_id, query_seleccionada->prioridad,
                                 query_actual->query_id, query_actual->prioridad);
                        log_info(logger, "Query %d vuelve a READY - Esperará hasta que haya worker libre", 
                                 query_seleccionada->query_id);
                        
                        // Devolver la query a READY
                        list_add(lista_queries_ready, query_seleccionada);
                        worker_seleccionado = NULL;
                    }
                }
            } else {
                log_warning(logger, "No hay workers disponibles para desalojar");
                // Devolver query a READY
                list_add(lista_queries_ready, query_seleccionada);
                worker_seleccionado = NULL;
            }
        }
    }
    
    // ===== ASIGNAR QUERY A WORKER =====
    if (worker_seleccionado != NULL && query_seleccionada != NULL) {
        log_info(logger, "╔══════════════════════════════════════╗");
        log_info(logger, "║     ASIGNACIÓN DE QUERY A WORKER     ║");
        log_info(logger, "║ Query ID:    %-33d ║", query_seleccionada->query_id);
        log_info(logger, "║ Worker ID:   %-33d ║", worker_seleccionado->worker_id);
        log_info(logger, "║ Prioridad:   %-33d ║", query_seleccionada->prioridad);
        log_info(logger, "║ Path:        %-33s ║", query_seleccionada->path_query);
        log_info(logger, "╚══════════════════════════════════════╝");
        
        enviar_query_a_worker(query_seleccionada, worker_seleccionado);
    } else {
        log_debug(logger, "No se pudo realizar ninguna asignación en esta planificación");
    }
    
    log_debug(logger, "=== FIN PLANIFICACIÓN ===");
    
    pthread_mutex_unlock(&mutex_workers);
    pthread_mutex_unlock(&mutex_queries);
    pthread_mutex_unlock(&mutex_planificacion);
}

void finalizar_query(t_query* query, const char* motivo) {
    query->estado = QUERY_EXIT;
    enviar_finalizacion_a_query_control(query->socket_query_control, motivo);
    
    if (query->worker_asignado != -1) {
        logging_finalizacion_query(query->query_id, query->worker_asignado);
    }
}

void cancelar_query(t_query* query) {
    query->cancelada = true;
    
    if (query->estado == QUERY_READY) {
        finalizar_query(query, "Query Control desconectado");
    } else if (query->estado == QUERY_EXEC) {
        t_worker* worker = buscar_worker_por_id(query->worker_asignado);
        if (worker != NULL) {
            desalojar_query_de_worker(worker, "DESCONEXION");
        }
        finalizar_query(query, "Query Control desconectado");
    }
}

t_query* buscar_query_por_id(int query_id) {
    for (int i = 0; i < list_size(lista_queries_ready); i++) {
        t_query* query = list_get(lista_queries_ready, i);
        if (query->query_id == query_id) {
            return query;
        }
    }
    return NULL;
}

t_query* buscar_query_por_socket(int socket_qc) {
    for (int i = 0; i < list_size(lista_queries_ready); i++) {
        t_query* query = list_get(lista_queries_ready, i);
        if (query->socket_query_control == socket_qc) {
            return query;
        }
    }
    return NULL;
}

void eliminar_query(t_query* query) {
    if (query != NULL) {
        if (query->path_query != NULL) {
            free(query->path_query);
        }
        free(query);
    }
}


// WORKER
t_worker* crear_worker(int socket_worker) {
    t_worker* worker = malloc(sizeof(t_worker));
    
    worker->worker_id = contador_worker_id++;  // Valor por defecto
    worker->worker_id_str = NULL;              // Inicializar como NULL
    worker->socket_worker = socket_worker;
    worker->ocupado = false;
    worker->conectado = true;
    worker->query_actual = -1;
    
    return worker;
}

void agregar_worker(t_worker* worker) {
    list_add(lista_workers, worker);
}

t_worker* obtener_worker_libre(void) {
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* worker = list_get(lista_workers, i);
        if (!worker->ocupado && worker->conectado) {
            log_debug(logger, "Worker %d está libre", worker->worker_id);
            return worker;
        }
    }
    return NULL;
}

t_worker* seleccionar_worker_prioridades(t_query* query_nueva) {
    t_worker* worker_libre = obtener_worker_libre();
    
    if (worker_libre != NULL) {
        return worker_libre;
    }
    
    // No hay workers libres, buscar uno con menor prioridad
    t_worker* worker_menor_prioridad = obtener_worker_con_menor_prioridad();
    
    if (worker_menor_prioridad != NULL) {
        t_query* query_actual = buscar_query_por_id(worker_menor_prioridad->query_actual);
        
        if (query_actual != NULL && query_nueva->prioridad < query_actual->prioridad) {
            // Desalojar query actual
            desalojar_query_de_worker(worker_menor_prioridad, "PRIORIDAD");
            return worker_menor_prioridad;
        }
    }
    
    return NULL;
}

t_worker* obtener_worker_con_menor_prioridad(void) {
    t_worker* worker_menor = NULL;
    int menor_prioridad = -1;  // Buscar el MAYOR número (menor prioridad)
    
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* worker = list_get(lista_workers, i);
        
        if (worker->ocupado && worker->conectado) {
            t_query* query = buscar_query_por_id(worker->query_actual);
            
            if (query != NULL) {
                // Buscar la query con MAYOR número (menor prioridad)
                if (menor_prioridad == -1 || query->prioridad > menor_prioridad) {
                    menor_prioridad = query->prioridad;
                    worker_menor = worker;
                }
            }
        }
    }
    
    if (worker_menor != NULL) {
        log_debug(logger, "Worker con menor prioridad: Worker %d (prioridad: %d)", 
                 worker_menor->worker_id, menor_prioridad);
    }
    
    return worker_menor;
}

t_worker* buscar_worker_por_id(int worker_id) {
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* worker = list_get(lista_workers, i);
        if (worker->worker_id == worker_id) {
            return worker;
        }
    }
    return NULL;
}

void procesar_mensajes_worker(t_worker* worker) {
    bool seguir_procesando = true;
    
    while (seguir_procesando && worker->conectado) {
        // Usar peek para ver si hay datos sin bloquear
        int bytes_disponibles;
        if (ioctl(worker->socket_worker, FIONREAD, &bytes_disponibles) == 0) {
            if (bytes_disponibles == 0) {
                usleep(100000); // 100ms
                continue;
            }
        }
        
        // Recibir código de operación primero
        op_code cod_op;
        ssize_t bytes = recv(worker->socket_worker, &cod_op, sizeof(op_code), MSG_WAITALL);
        
        if (bytes <= 0) {
            log_warning(logger, "Worker %d desconectado", worker->worker_id);
            seguir_procesando = false;
            break;
        }
        
        log_info(logger, "Recibido cod_op: %d del Worker %d", cod_op, worker->worker_id);
        
        // Procesar según el código de operación
        switch (cod_op) {
            case MENSAJE_LECTURA: {
                // Notificación de inicio de lectura (303)
                // IMPORTANTE: Consumir el resto del paquete que contiene query_id
                t_list* elementos = recibir_paquete(logger, worker->socket_worker);
                
                if (elementos != NULL && list_size(elementos) > 0) {
                    // Extraer query_id del primer elemento
                    uint32_t query_id_notif;
                    void* elem = list_get(elementos, 0);
                    memcpy(&query_id_notif, elem, sizeof(uint32_t));
                    
                    log_info(logger, "Worker %d notifica inicio de operación READ - Query %u", 
                             worker->worker_id, query_id_notif);
                    
                    list_destroy_and_destroy_elements(elementos, free);
                } else {
                    log_info(logger, "Worker %d notifica inicio de operación READ - Query %d", 
                             worker->worker_id, worker->query_actual);
                    if (elementos) list_destroy_and_destroy_elements(elementos, free);
                }
                break;
            }
                
            case RESULTADO_READ: {
                // Resultado completo del READ (210)
                log_info(logger, "Procesando resultado de READ del Worker %d", worker->worker_id);
                
                // Recibir usando recibir_paquete() para obtener lista de elementos
                t_list* elementos = recibir_paquete(logger, worker->socket_worker);
                
                if (elementos == NULL || list_size(elementos) < 3) {
                    log_error(logger, "Error al recibir elementos de RESULTADO_READ");
                    if (elementos) list_destroy_and_destroy_elements(elementos, free);
                    break;
                }
                
                // Parsear elementos: [query_id, size, datos]
                // Elemento 0: query_id (4 bytes)
                uint32_t query_id_recibido;
                void* elem0 = list_get(elementos, 0);
                memcpy(&query_id_recibido, elem0, sizeof(uint32_t));
                
                // Elemento 1: size (4 bytes)
                uint32_t size_datos;
                void* elem1 = list_get(elementos, 1);
                memcpy(&size_datos, elem1, sizeof(uint32_t));
                
                // Elemento 2: datos (size bytes)
                char* datos_leidos = (char*)list_get(elementos, 2);
                
                // Validar
                if (size_datos == 0 || datos_leidos == NULL) {
                    log_error(logger, "Datos READ inválidos");
                    list_destroy_and_destroy_elements(elementos, free);
                    break;
                }
                
                // Copiar datos antes de liberar la lista
                char* datos_copia = malloc(size_datos + 1);
                if (datos_copia) {
                    memcpy(datos_copia, datos_leidos, size_datos);
                    datos_copia[size_datos] = '\0';
                    
                    // ===== MOSTRAR RESULTADO EN CONSOLA DEL MASTER =====
                    printf("\n");
                    printf("╔═════════════════════════════════════════════════╗\n");
                    printf("║         RESULTADO READ - MASTER                 ║\n");
                    printf("╠═════════════════════════════════════════════════╣\n");
                    printf("║ Query ID:  %-36u ║\n", query_id_recibido);
                    printf("║ Worker ID: %-36d ║\n", worker->worker_id);
                    printf("║ Tamaño:    %-36u ║\n", size_datos);
                    printf("╠═════════════════════════════════════════════════╣\n");
                    printf("║ Datos leídos:                                   ║\n");
                    
                    size_t len_datos = strlen(datos_copia);
                    if (len_datos <= 46) {
                        printf("║ '%s'%-*s║\n", datos_copia, 
                               (int)(46 - len_datos), "");
                    } else {
                        printf("║ '%.43s...'%-*s║\n", datos_copia, 0, "");
                    }
                    
                    printf("╚═════════════════════════════════════════════════╝\n");
                    printf("\n");
                    
                    log_info(logger, "✓ READ completado - Query %u | Worker %d | Tamaño: %u bytes | Datos: '%s'",
                             query_id_recibido, worker->worker_id, size_datos, datos_copia);
                    
                    free(datos_copia);
                }
                
                // Liberar lista de elementos
                list_destroy_and_destroy_elements(elementos, free);
                break;
            }
                
            case QUERY_FINALIZADA: {
                procesar_finalizacion_worker(worker);
                break;
            }
                
            case ERROR_EJECUCION: {
                procesar_error_worker(worker);
                break;
            }
                
            default:
                log_warning(logger, "Código de operación desconocido del Worker %d: %d", 
                           worker->worker_id, cod_op);
                break;
        }
    }
}

void procesar_lectura_worker(t_log* logger, t_worker* worker, void* buffer) {
    log_info(logger, "Worker %d notifica inicio de operación READ - Query %d", worker->worker_id, worker->query_actual);

    // Liberar buffer
    if (buffer != NULL) {
        free(buffer);
    }
}

void procesar_finalizacion_worker(t_worker* worker) {
    log_info(logger, "Procesando finalización de query del Worker %d", worker->worker_id);
    
    pthread_mutex_lock(&mutex_queries);
    t_query* query = buscar_query_por_id(worker->query_actual);
    
    if (query != NULL && !query->cancelada) {
        // Enviar confirmación al Worker
        enviar_ok(worker->socket_worker);
        
        // Finalizar la query
        finalizar_query(query, "Query ejecutada correctamente");
        
        log_info(logger, "Query %d finalizada exitosamente", query->query_id);
    } else {
        log_warning(logger, "No se pudo finalizar query - no encontrada o cancelada");
        // Enviar error al Worker
        int error = htonl(OP_ERROR);
        send(worker->socket_worker, &error, sizeof(int), MSG_NOSIGNAL);
    }
    
    pthread_mutex_unlock(&mutex_queries);
    
    worker->ocupado = false;
    worker->query_actual = -1;
    
    // Planificar siguiente query
    planificar_siguiente_query();
}

void eliminar_worker(t_worker* worker) {
    if (worker != NULL) {
        worker->conectado = false;
        list_remove_element(lista_workers, worker);
        close(worker->socket_worker);
        free(worker);
    }
}

void procesar_error_worker(t_worker* worker) {
    void* buffer = NULL;
    int cod_op = recibir_paquete_completo(logger, worker->socket_worker, &buffer);
    
    if (cod_op <= 0) {
        log_error(logger, "Error al recibir mensaje de error del Worker %d", worker->worker_id);
        return;
    }
    
    char* mensaje_error = NULL;
    if (buffer != NULL && ((t_buffer*)buffer)->size > 0) {
        mensaje_error = strdup(((t_buffer*)buffer)->stream);
    } else {
        mensaje_error = strdup("Error desconocido");
    }
    
    pthread_mutex_lock(&mutex_queries);
    t_query* query = buscar_query_por_id(worker->query_actual);
    
    if (query != NULL && !query->cancelada) {
        log_error(logger, "Error en ejecución de Query %d: %s", 
                 query->query_id, mensaje_error);
        finalizar_query(query, mensaje_error);
    }
    
    pthread_mutex_unlock(&mutex_queries);
    
    if (mensaje_error != NULL) {
        free(mensaje_error);
    }
    
    if (buffer != NULL) {
        free(buffer);
    }
    
    worker->ocupado = false;
    worker->query_actual = -1;
    
    // Planificar siguiente query
    planificar_siguiente_query();
}


// COMUNICACIÓN QUERY CONTROL
void recibir_solicitud_query_control(int socket_qc, char** path_query, int* prioridad) {
    log_info(logger, "Recibiendo solicitud de Query Control...");
    
    t_list* elementos = recibir_paquete(logger, socket_qc);
    if (elementos == NULL) {
        log_error(logger, "Error al recibir paquete de Query Control");
        *path_query = NULL;
        return;
    }

    if (list_size(elementos) < 2) {
        log_error(logger, "Paquete inválido: se esperaban al menos 2 elementos (path, prioridad)");
        list_destroy_and_destroy_elements(elementos, free);
        *path_query = NULL;
        return;
    }

    // El primer elemento es el path (incluye \0 si fue enviado así)
    char* elemento_path = (char*)list_get(elementos, 0);
    // Asegurarse de copiarlo para que el caller pueda liberar
    *path_query = strdup(elemento_path);

    // El segundo elemento es la prioridad (bytes de un int)
    void* elemento_prio = list_get(elementos, 1);
    if (elemento_prio != NULL) {
        memcpy(prioridad, elemento_prio, sizeof(int));
    } else {
        *prioridad = 0;
    }

    log_info(logger, "Path recibido como string: '%s'", *path_query);
    log_info(logger, "Prioridad recibida: %d", *prioridad);

    // Liberar elementos recibidos
    list_destroy_and_destroy_elements(elementos, free);
}

void enviar_query_a_ejecutar(t_worker* worker, t_query* query) {
    log_info(logger, "Enviando Query %d al Worker %d", query->query_id, worker->worker_id);

    // Crear paquete con EJECUTAR_QUERY
    t_paquete* paquete = crear_paquete(EJECUTAR_QUERY, logger);
    
    if (paquete == NULL) {
        log_error(logger, "Error al crear paquete para enviar query al worker");
        return;
    }

    // Agregar query_id
    agregar_a_paquete(paquete, &query->query_id, sizeof(int));
    log_info(logger, "Query ID agregado: %d", query->query_id);
    
    // Agregar PC
    agregar_a_paquete(paquete, &query->pc, sizeof(int));
    log_info(logger, "PC agregado: %d", query->pc);
    
    // Agregar path de la query (con tamaño)
    uint32_t tam_path = strlen(query->path_query) + 1; // +1 para el \0
    agregar_a_paquete(paquete, &tam_path, sizeof(uint32_t));
    agregar_a_paquete(paquete, query->path_query, tam_path);
    log_info(logger, "Path agregado: %s (tamaño: %u)", query->path_query, tam_path);
    
    // Enviar paquete completo
    enviar_paquete(paquete, worker->socket_worker);
    
    log_info(logger, "Query %d enviada exitosamente al Worker %d - Total bytes: %d", 
             query->query_id, worker->worker_id, paquete->buffer->size);

    // Liberar paquete
    eliminar_paquete(paquete);
}

void solicitar_desalojo_worker(t_worker* worker) {
    op_code cod_op = DESALOJAR_QUERY;
    send(worker->socket_worker, &cod_op, sizeof(op_code), MSG_NOSIGNAL);
}

int recibir_contexto_desalojo(t_worker* worker) {
    int pc;
    ssize_t bytes = recv(worker->socket_worker, &pc, sizeof(int), MSG_WAITALL);
    
    if (bytes <= 0) {
        log_error(logger, "Error al recibir contexto de desalojo del Worker %d", worker->worker_id);
        return 0;
    }
    
    return pc;
}

void enviar_finalizacion_a_query_control(int socket_qc, const char* motivo) {
    op_code cod_op = QUERY_FINALIZADA;
    send(socket_qc, &cod_op, sizeof(op_code), MSG_NOSIGNAL);
    
    uint32_t tam_motivo = strlen(motivo);
    send(socket_qc, &tam_motivo, sizeof(uint32_t), MSG_NOSIGNAL);
    send(socket_qc, motivo, tam_motivo, MSG_NOSIGNAL);
}


// LOGGING
void logging_conexion_query_control(t_query* query) {
    pthread_mutex_lock(&mutex_workers);
    int cantidad_workers = list_size(lista_workers);
    pthread_mutex_unlock(&mutex_workers);
    
    log_info(logger, "## Query Control conectado | Query ID: %d | Prioridad: %d | Path: %s | Workers disponibles: %d",
             query->query_id, query->prioridad, query->path_query, cantidad_workers);
}

void logging_conexion_worker(t_worker* worker) {
    pthread_mutex_lock(&mutex_workers);
    int cantidad_workers = list_size(lista_workers);
    pthread_mutex_unlock(&mutex_workers);
    
    log_info(logger, "## Worker conectado | Worker ID: %d | Total Workers: %d",
             worker->worker_id, cantidad_workers);
}

void logging_desconexion_worker(t_worker* worker, int query_id) {
    pthread_mutex_lock(&mutex_workers);
    int cantidad_workers = list_size(lista_workers);
    pthread_mutex_unlock(&mutex_workers);
    
    if (query_id != -1) {
        log_warning(logger, "## Worker desconectado | Worker ID: %d | Query en ejecución: %d | Workers restantes: %d",
                   worker->worker_id, query_id, cantidad_workers);
    } else {
        log_info(logger, "## Worker desconectado | Worker ID: %d | Workers restantes: %d",
                worker->worker_id, cantidad_workers);
    }
}

void logging_envio_query(t_query* query, int worker_id) {
    printf("\n");
    printf("╔════════════════════════════════════════════════╗\n");
    printf("║            QUERY ENVIADA A WORKER              ║\n");
    printf("╠════════════════════════════════════════════════╣\n");
    printf("║ Query ID:      %-31d ║\n", query->query_id);
    printf("║ Worker ID:     %-31d ║\n", worker_id);
    printf("║ Prioridad:     %-31d ║\n", query->prioridad);
    printf("║ Estado:        %-31s ║\n", "READY → EXEC");
    printf("╚════════════════════════════════════════════════╝\n");
    printf("\n");
    
    log_info(logger, "Planificación - Query %d asignada a Worker %d | Prioridad: %d | PC: %d",
             query->query_id, worker_id, query->prioridad, query->pc);
}

void logging_desalojo_query(t_query* query, int worker_id, const char* motivo) {
    printf("\n");
    printf("╔════════════════════════════════════════════════╗\n");
    printf("║              QUERY DESALOJADA                  ║\n");
    printf("╠════════════════════════════════════════════════╣\n");
    printf("║ Query ID:      %-31d ║\n", query->query_id);
    printf("║ Worker ID:     %-31d ║\n", worker_id);
    printf("║ Prioridad:     %-31d ║\n", query->prioridad);
    printf("║ PC guardado:   %-31d ║\n", query->pc);
    printf("║ Motivo:        %-31s ║\n", motivo);
    printf("║ Estado:        %-31s ║\n", "EXEC → READY");
    printf("╚════════════════════════════════════════════════╝\n");
    printf("\n");
    
    log_info(logger, "Desalojo - Query %d desalojada de Worker %d | Motivo: %s | PC guardado: %d",
             query->query_id, worker_id, motivo, query->pc);
}

void logging_finalizacion_query(int query_id, int worker_id) {
    log_info(logger, "Finalización - Query %d completada en Worker %d",
             query_id, worker_id);
}

void logging_cambio_prioridad(int query_id, int prioridad_anterior, int prioridad_nueva) {
    log_info(logger, "Aging - Query %d | Prioridad: %d -> %d",
             query_id, prioridad_anterior, prioridad_nueva);
}

void logging_envio_lectura(int query_id, int worker_id) {
    log_debug(logger, "Lectura reenviada - Query %d desde Worker %d a Query Control",
              query_id, worker_id);
}


// MAIN FUNCTION
int main(int argc, char* argv[]) {
    saludar("master");
    
    // DEBUG: Mostrar directorio actual
    char cwd[1024];
    if (getcwd(cwd, sizeof(cwd)) != NULL) {
        printf("Directorio actual: %s\n", cwd);
        fprintf(stderr, "Directorio actual: %s\n", cwd);
    }

    // Validar argumentos
    if (argc != 2) {
        fprintf(stderr, "Uso: %s [archivo_config]\n", argv[0]);
        fprintf(stderr, "Ejemplo: ./bin/master master.config\n");
        fprintf(stderr, "Ejemplo: ./bin/master ../master.config\n");
        return EXIT_FAILURE;
    }
    
    // Cargar configuración
    config_global = cargar_configuracion_master(argv[1]);
    if (config_global == NULL) {
        fprintf(stderr, "Error al cargar la configuración\n");
        return EXIT_FAILURE;
    }
    
    // Inicializar logger
    logger = log_create("master.log", "Master", true, 
                        log_level_from_string(config_global->log_level));
    
    if (logger == NULL) {
        fprintf(stderr, "Error al crear el logger\n");
        destruir_config_master(config_global);
        return EXIT_FAILURE;
    }
    
    log_info(logger, "=== Iniciando Master ===");
    log_info(logger, "Puerto de escucha: %d", config_global->puerto_escucha);
    log_info(logger, "Algoritmo de planificación: %s", config_global->algoritmo_planificacion);
    log_info(logger, "Tiempo de aging: %d ms", config_global->tiempo_aging);
    log_info(logger, "Nivel de log: %s", config_global->log_level);
    
    // Inicializar estructuras
    inicializar_estructuras_master();
    
    // Iniciar hilo de aging si está configurado
    if (config_global->tiempo_aging > 0 && 
        strcmp(config_global->algoritmo_planificacion, "PRIORIDADES") == 0) {
        pthread_create(&hilo_aging, NULL, proceso_aging, NULL);
        log_info(logger, "Hilo de aging iniciado");
    }
    
    // Iniciar servidor
    iniciar_servidor_master();
    
    // Esperar finalización del sistema
    log_info(logger, "Sistema Master finalizando...");
    
    // Limpiar recursos
    sistema_activo = false;
    if (config_global->tiempo_aging > 0 && 
        strcmp(config_global->algoritmo_planificacion, "PRIORIDADES") == 0) {
        pthread_join(hilo_aging, NULL);
    }
    
    destruir_estructuras_master();
    destruir_config_master(config_global);
    log_destroy(logger);
    
    return EXIT_SUCCESS;
}
