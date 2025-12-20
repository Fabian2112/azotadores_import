#include "master.h"
#include <cliente.h>
#include <server.h>

// ==================== VARIABLES GLOBALES ====================
t_log* logger = NULL;
t_config_master* config_global = NULL;
t_list* lista_queries_ready = NULL;
t_list* lista_queries_exec = NULL; 
t_list* lista_workers = NULL;
int contador_query_id = 1;
pthread_mutex_t mutex_queries;
pthread_mutex_t mutex_workers;
pthread_mutex_t mutex_planificacion;
pthread_t hilo_planificador;
bool sistema_activo = true;
t_list* lista_todas_queries = NULL;

//   NUEVAS VARIABLES PARA PLANIFICADOR ÚNICO
pthread_cond_t cond_planificador;
pthread_mutex_t mutex_cond_planificador;
bool hay_trabajo_pendiente = false;



void lock_lista_queries(void) {
    pthread_mutex_lock(&mutex_queries);
}

void unlock_lista_queries(void) {
    pthread_mutex_unlock(&mutex_queries);
}

void lock_lista_workers(void) {
    pthread_mutex_lock(&mutex_workers);
}

void unlock_lista_workers(void) {
    pthread_mutex_unlock(&mutex_workers);
}

// ==================== SEÑALIZACIÓN ====================


void despertar_planificador(void) {
    pthread_mutex_lock(&mutex_cond_planificador);
    hay_trabajo_pendiente = true;
    pthread_cond_signal(&cond_planificador);
    pthread_mutex_unlock(&mutex_cond_planificador);
    
    log_debug(logger, "Planificador despertado");
}

// ==================== HILO PLANIFICADOR ÚNICO ====================

void* proceso_planificador(void* args) {
    (void)args;
    log_info(logger, "═══════════════════════════════════════════════");
    log_info(logger, "🚀 HILO PLANIFICADOR INICIADO");
    log_info(logger, "═══════════════════════════════════════════════");
    
    while (sistema_activo) {
        // Esperar señal de trabajo
        pthread_mutex_lock(&mutex_cond_planificador);
        while (!hay_trabajo_pendiente && sistema_activo) {
            log_debug(logger, "💤 Planificador esperando trabajo...");
            pthread_cond_wait(&cond_planificador, &mutex_cond_planificador);
        }
        
        if (!sistema_activo) {
            pthread_mutex_unlock(&mutex_cond_planificador);
            break;
        }
        
        hay_trabajo_pendiente = false;
        pthread_mutex_unlock(&mutex_cond_planificador);
        
        // Ejecutar planificación
        log_info(logger, "🔄 Planificador ejecutando...");
        planificar_siguiente_query();
        
        // Pequeña pausa para evitar busy waiting
        usleep(10000); // 10ms
    }
    
    log_info(logger, "🛑 HILO PLANIFICADOR FINALIZADO");
    return NULL;
}

// ==================== AGING INDIVIDUAL POR QUERY ====================

void* proceso_aging_individual(void* args) {
    t_query* query = (t_query*)args;
    
    log_info(logger, "🕐 Aging iniciado para Query %d", query->query_id);
    
    while (query->aging_activo && sistema_activo) {
        usleep(config_global->tiempo_aging * 1000);
        
        pthread_mutex_lock(&query->mutex_aging);
        
        // Solo aplicar aging si está en READY
        if (!query->aging_activo) {
            pthread_mutex_unlock(&query->mutex_aging);
            break;
        }
        
        if (query->estado != QUERY_READY) {
            pthread_mutex_unlock(&query->mutex_aging);
            continue;
        }
        
        query->ciclos_en_ready++;
        
        if (query->prioridad > 0 && query->ciclos_en_ready >= 1) {
            int prioridad_anterior = query->prioridad;
            int nueva_prioridad = query->prioridad - 1;
            
            if (nueva_prioridad < 0) {
                nueva_prioridad = 0;
            }
            
            query->prioridad = nueva_prioridad;
            query->ciclos_en_ready = 0;
            
            pthread_mutex_unlock(&query->mutex_aging);
            
            log_info(logger, "┌────────────────────────────────────────┐");
            log_info(logger, "│    AGING APLICADO - Query %d           │", query->query_id);
            log_info(logger, "├────────────────────────────────────────┤");
            log_info(logger, "│ Prioridad: %d → %-21d │", prioridad_anterior, nueva_prioridad);
            log_info(logger, "└────────────────────────────────────────┘");
            
            logging_cambio_prioridad(query->query_id, prioridad_anterior, nueva_prioridad);
            
            // Despertar planificador por cambio de prioridad
            despertar_planificador();
        } else {
            pthread_mutex_unlock(&query->mutex_aging);
        }
    }
    
    log_info(logger, "🕐 Aging finalizado para Query %d", query->query_id);
    return NULL;
}

// ==================== INICIALIZACIÓN ====================



void inicializar_estructuras_master(void) {
    lista_queries_ready = list_create();
    lista_queries_exec = list_create();
    lista_workers = list_create();
    lista_todas_queries = list_create();
    
    if (lista_queries_ready == NULL || lista_queries_exec == NULL || 
        lista_workers == NULL || lista_todas_queries == NULL) {
        log_error(logger, "Error crítico: No se pudieron crear las listas");
        exit(EXIT_FAILURE);
    }
        
    log_info(logger, "Estructuras inicializadas:");

    log_info(logger, "lista_queries_ready: %d", list_size(lista_queries_ready));
    log_info(logger, "lista_queries_exec: %d", list_size(lista_queries_exec));
    log_info(logger, "lista_todas_queries: %d", list_size(lista_todas_queries));


    log_info(logger, "   - lista_workers: %d workers", list_size(lista_workers));

        
    pthread_mutex_init(&mutex_queries, NULL);
    pthread_mutex_init(&mutex_workers, NULL);
    pthread_mutex_init(&mutex_planificacion, NULL);
    
    //   INICIALIZAR SINCRONIZACIÓN DEL PLANIFICADOR
    pthread_mutex_init(&mutex_cond_planificador, NULL);
    pthread_cond_init(&cond_planificador, NULL);
    
    log_info(logger, "Mutex y variables de condición inicializados");
}

void destruir_estructuras_master(void) {
    pthread_mutex_lock(&mutex_queries);
    if (lista_queries_ready != NULL) {
        list_destroy_and_destroy_elements(lista_queries_ready, (void*)eliminar_query);
    }
    if (lista_queries_exec != NULL) {
        list_destroy_and_destroy_elements(lista_queries_exec, (void*)eliminar_query);
    }
    if (lista_todas_queries != NULL) { 
        list_destroy_and_destroy_elements(lista_todas_queries, (void*)eliminar_query);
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
    pthread_mutex_destroy(&mutex_cond_planificador);
    pthread_cond_destroy(&cond_planificador);
    
    log_info(logger, "Estructuras del Master destruidas");
}

// ==================== SERVIDOR ==================== (REVISAR)
/*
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

        log_info(logger, "Nuevo cliente conectado - Socket: %d", socket_cliente);
        
        // Recibir handshake para identificar tipo de módulo
        op_code cod_op;
        ssize_t bytes = recv(socket_cliente, &cod_op, sizeof(op_code), MSG_WAITALL);
        
        if (bytes <= 0) {
            log_warning(logger, "Cliente se desconectó antes del handshake");
            close(socket_cliente);
            continue;
        }

        log_info(logger, "Handshake recibido: código %d", cod_op);
        
        // Crear argumentos para el hilo
        t_args_hilo* args = malloc(sizeof(t_args_hilo));
        args->socket_cliente = socket_cliente;
        
        pthread_t hilo_cliente;
        const char* nombre_modulo = "Desconocido";
        
        switch (cod_op) {
            case QUERY_CONTROL:
                nombre_modulo = "Query Control";
                log_info(logger, "## Se conecta el Query Control - Socket: %d", socket_cliente);
                args->tipo_modulo = MASTER;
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

            case HANDSHAKE_QUERY_CONTROL:
                nombre_modulo = "Query Control";
                log_info(logger, "## Se conecta el Query Control - Socket: %d", socket_cliente);

                // 1️. ENVIAR CONFIRMACION
                op_code conf = CONFIRMATION;
                send(socket_cliente, &conf, sizeof(op_code), 0);

                // 2️. Crear hilo
                args->tipo_modulo = QUERY_CONTROL;
                pthread_create(&hilo_cliente, NULL, atender_query_control, args);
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
*/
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

        log_info(logger, "Nuevo cliente conectado - Socket: %d", socket_cliente);
        
        op_code cod_op;
        ssize_t bytes = recv(socket_cliente, &cod_op, sizeof(op_code), MSG_WAITALL);
        
        if (bytes <= 0) {
            log_warning(logger, "Cliente se desconectó antes del handshake");
            close(socket_cliente);
            continue;
        }

        log_info(logger, "Handshake recibido: código %d", cod_op);
        
        t_args_hilo* args = malloc(sizeof(t_args_hilo));
        args->socket_cliente = socket_cliente;
        
        pthread_t hilo_cliente;
        
        switch (cod_op) {
            case QUERY_CONTROL:
            case HANDSHAKE_QUERY_CONTROL:
                log_info(logger, "## Se conecta el Query Control - Socket: %d", socket_cliente);
                
                op_code conf = CONFIRMATION;
                send(socket_cliente, &conf, sizeof(op_code), 0);
                
                args->tipo_modulo = QUERY_CONTROL;
                pthread_create(&hilo_cliente, NULL, atender_query_control, args);
                pthread_detach(hilo_cliente);
                break;
                
            case WORKER:
            case HANDSHAKE_WORKER:
                log_info(logger, "## Se conecta un Worker - Socket: %d", socket_cliente);
                args->tipo_modulo = WORKER;
                pthread_create(&hilo_cliente, NULL, atender_worker_mejorado, args);
                pthread_detach(hilo_cliente);
                break;
                
            default:
                log_warning(logger, "Tipo de módulo no reconocido: %d", cod_op);
                close(socket_cliente);
                free(args);
                break;
        }
    }
    
    close(socket_servidor);
}

// ==================== PLANIFICACIÓN ====================

t_query* obtener_query_mayor_prioridad(void) {
    if (list_is_empty(lista_queries_ready)) {
        return NULL;
    }
    
    t_query* query_mayor = NULL;
    int index_mayor = -1;
    int mayor_prioridad = 999999;
   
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
        log_debug(logger, "Query %d removida de READY (prioridad %d)", 
                 query_mayor->query_id, query_mayor->prioridad);
    }
    
    return query_mayor;
}

// Busca la query con MENOR prioridad en EXEC (mayor número)
t_query* buscar_query_exec_menor_prioridad(void) {
    if (list_is_empty(lista_queries_exec)) {
        return NULL;
    }
    
    t_query* query_menor = NULL;
    int menor_prioridad = -1;  // Buscamos el MAYOR número (peor prioridad)
    
    for (int i = 0; i < list_size(lista_queries_exec); i++) {
        t_query* q = list_get(lista_queries_exec, i);
        
        if (q->estado == QUERY_EXEC) {
            if (menor_prioridad == -1 || q->prioridad > menor_prioridad) {
                menor_prioridad = q->prioridad;
                query_menor = q;
            }
        }
    }
    
    if (query_menor != NULL) {
        log_debug(logger, "Query en EXEC con menor prioridad: Query %d (prioridad %d, Worker %d)",
                 query_menor->query_id, query_menor->prioridad, query_menor->worker_asignado);
    }
    
    return query_menor;
}

t_worker* buscar_worker_libre_unsafe(void) {
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* worker = list_get(lista_workers, i);
        if (worker->conectado && !worker->ocupado && !worker->estado_desalojo) {
            return worker;
        }
    }
    return NULL;
}

void planificar_siguiente_query(void) {
    log_info(logger, "═══════════════════════════════════════════════");
    log_info(logger, "🔄 PLANIFICACIÓN - Algoritmo: %s", 
             config_global->algoritmo_planificacion);
    log_info(logger, "═══════════════════════════════════════════════");

    pthread_mutex_lock(&mutex_queries);
    pthread_mutex_lock(&mutex_workers);
    pthread_mutex_lock(&mutex_planificacion);
    
    int queries_ready = list_size(lista_queries_ready);
    int queries_exec = list_size(lista_queries_exec);
    int workers_total = list_size(lista_workers);
    
    log_info(logger, "Estado: %d READY, %d EXEC, %d workers totales", 
             queries_ready, queries_exec, workers_total);
    
    int workers_libres = 0;
    for (int i = 0; i < workers_total; i++) {
        t_worker* w = list_get(lista_workers, i);
        if (w->conectado && !w->ocupado && !w->estado_desalojo) {
            workers_libres++;
        }
    }
    
    log_info(logger, "Workers libres: %d", workers_libres);
    
    if (queries_ready == 0) {
        log_info(logger, "❌ No hay queries en READY");
        goto cleanup;
    }
    
    if (workers_total == 0) {
        log_warning(logger, "❌ No hay workers conectados");
        goto cleanup;
    }
    
    // ════════════════ ALGORITMO FIFO ════════════════
    if (strcmp(config_global->algoritmo_planificacion, "FIFO") == 0) {
        log_info(logger, "Ejecutando algoritmo FIFO");
        
        int queries_enviadas = 0;
        
        while (workers_libres > 0 && !list_is_empty(lista_queries_ready)) {
            t_query* query = list_get(lista_queries_ready, 0);
            list_remove(lista_queries_ready, 0);
            
            t_worker* worker = buscar_worker_libre_unsafe();
            
            if (worker == NULL) {
                list_add_in_index(lista_queries_ready, 0, query);
                log_warning(logger, "No hay workers libres");
                break;
            }
            
            log_info(logger, "FIFO: Asignando Query %d → Worker %d", 
                     query->query_id, worker->worker_id);
            
            worker->ocupado = true;
            worker->query_actual = query->query_id;
            
            //   MOVER A EXEC (detiene aging automáticamente)
            pthread_mutex_unlock(&mutex_planificacion);
            pthread_mutex_unlock(&mutex_workers);
            pthread_mutex_unlock(&mutex_queries);
            
            mover_query_a_exec(query, worker->worker_id);
            
            enviar_query_a_ejecutar(worker, query);
            logging_envio_query(query, worker->worker_id);
            
            log_info(logger, "  Query %d enviada a Worker %d", 
                     query->query_id, worker->worker_id);
            
            queries_enviadas++;
            workers_libres--;
            
            pthread_mutex_lock(&mutex_queries);
            pthread_mutex_lock(&mutex_workers);
            pthread_mutex_lock(&mutex_planificacion);
        }
        
        log_info(logger, "FIFO: %d queries enviadas", queries_enviadas);
    }
    
    // ════════════════ ALGORITMO PRIORIDADES ════════════════
    else if (strcmp(config_global->algoritmo_planificacion, "PRIORIDADES") == 0) {
        log_info(logger, "Ejecutando algoritmo PRIORIDADES");
        
        if (list_is_empty(lista_queries_ready)) {
            log_info(logger, "No hay queries para planificar");
            goto cleanup;
        }
        
        t_query* query_mayor = obtener_query_mayor_prioridad();
        
        if (query_mayor == NULL) {
            log_warning(logger, "No se pudo obtener query de mayor prioridad");
            goto cleanup;
        }
        
        log_info(logger, "Query de mayor prioridad: %d (prioridad=%d)", 
                 query_mayor->query_id, query_mayor->prioridad);
        
        t_worker* worker_asignado = buscar_worker_libre_unsafe();
        
        if (worker_asignado != NULL) {
            //   HAY WORKER LIBRE
            log_info(logger, "Worker libre encontrado: %d", worker_asignado->worker_id);
            
            worker_asignado->ocupado = true;
            worker_asignado->query_actual = query_mayor->query_id;
            
            log_info(logger, "   Query %d asignada a Worker %d", 
                     query_mayor->query_id, worker_asignado->worker_id);
            
            pthread_mutex_unlock(&mutex_planificacion);
            pthread_mutex_unlock(&mutex_workers);
            pthread_mutex_unlock(&mutex_queries);
            
            mover_query_a_exec(query_mayor, worker_asignado->worker_id);
            
            enviar_query_a_ejecutar(worker_asignado, query_mayor);
            logging_envio_query(query_mayor, worker_asignado->worker_id);
            
            log_info(logger, "  Query %d enviada a Worker %d", 
                     query_mayor->query_id, worker_asignado->worker_id);
            
            return;
        } 
        else {
            // ❌ NO HAY WORKER LIBRE - EVALUAR DESALOJO
            log_info(logger, "No hay workers libres, evaluando desalojo...");
            
            //   BUSCAR SOLO EN LISTA EXEC (OPTIMIZADO)
            t_query* query_exec_menor = buscar_query_exec_menor_prioridad();
            
            if (query_exec_menor == NULL) {
                log_info(logger, "No hay queries en EXEC para desalojar");
                list_add(lista_queries_ready, query_mayor);
                goto cleanup;
            }
            
            int prioridad_exec = query_exec_menor->prioridad;
            
            // Comparar prioridades
            if (query_mayor->prioridad < prioridad_exec) {
                //   DESALOJO JUSTIFICADO
                log_info(logger, "🔄 DESALOJO POR PRIORIDAD:");
                log_info(logger, "   Query nueva: %d (prioridad %d)", 
                        query_mayor->query_id, query_mayor->prioridad);
                log_info(logger, "   Query en EXEC: %d (prioridad %d) en Worker %d", 
                        query_exec_menor->query_id, prioridad_exec, 
                        query_exec_menor->worker_asignado);
                
                t_worker* worker_victima = buscar_worker_por_id(query_exec_menor->worker_asignado);
                
                if (worker_victima == NULL || !worker_victima->conectado) {
                    log_error(logger, "Worker %d no encontrado o desconectado", 
                             query_exec_menor->worker_asignado);
                    list_add(lista_queries_ready, query_mayor);
                    goto cleanup;
                }
                
                int pc_desalojo = desalojar_worker_seguro(worker_victima, "PRIORIDAD");
                
                bool desalojo_exitoso = (pc_desalojo >= 0);

                
                if (desalojo_exitoso) {
                    log_info(logger, "  Desalojo exitoso - Asignando Query %d a Worker %d",
                            query_mayor->query_id, worker_victima->worker_id);
                    
                    worker_victima->ocupado = true;
                    worker_victima->query_actual = query_mayor->query_id;
                    
                    pthread_mutex_unlock(&mutex_workers);
                    pthread_mutex_unlock(&mutex_queries);
                    
                    mover_query_a_exec(query_mayor, worker_victima->worker_id);
                    
                    enviar_query_a_ejecutar(worker_victima, query_mayor);
                    logging_envio_query(query_mayor, worker_victima->worker_id);
                    
                    log_info(logger, "  Query %d asignada exitosamente tras desalojo", 
                            query_mayor->query_id);
                } else {
                    log_error(logger, "❌ Desalojo falló");
                    
                    pthread_mutex_lock(&mutex_queries);
                    list_add(lista_queries_ready, query_mayor);
                    iniciar_aging_query(query_mayor);
                    pthread_mutex_unlock(&mutex_queries);
                }

                pthread_mutex_unlock(&mutex_planificacion);
                pthread_mutex_unlock(&mutex_queries);
                pthread_mutex_unlock(&mutex_workers);
                
                return;
            } 
            else {
                // ❌ NO SE JUSTIFICA DESALOJO
                log_info(logger, "Query %d no tiene prioridad suficiente para desalojar", 
                        query_mayor->query_id);
                log_info(logger, "   Query nueva: prioridad %d", query_mayor->prioridad);
                log_info(logger, "   Menor prioridad en EXEC: %d", prioridad_exec);
                
                list_add(lista_queries_ready, query_mayor);
                iniciar_aging_query(query_mayor);

                pthread_mutex_unlock(&mutex_planificacion);
                pthread_mutex_unlock(&mutex_queries);
                pthread_mutex_unlock(&mutex_workers);
            }
        }
    }
    else {
        log_error(logger, "Algoritmo '%s' no reconocido",
                 config_global->algoritmo_planificacion);
    }
    
cleanup:
    pthread_mutex_unlock(&mutex_planificacion);
    pthread_mutex_unlock(&mutex_workers);
    pthread_mutex_unlock(&mutex_queries);
    
    log_info(logger, "🏁 FIN PLANIFICACIÓN");
    log_info(logger, "═══════════════════════════════════════════════");
}

// ==================== MAIN ====================

int main(int argc, char* argv[]) {
    saludar("master");
    
    char cwd[1024];
    if (getcwd(cwd, sizeof(cwd)) != NULL) {
        printf("Directorio actual: %s\n", cwd);
    }

    if (argc != 2) {
        fprintf(stderr, "Uso: %s [archivo_config]\n", argv[0]);
        return EXIT_FAILURE;
    }
    
    config_global = cargar_configuracion_master(argv[1]);
    if (config_global == NULL) {
        fprintf(stderr, "Error al cargar la configuración\n");
        return EXIT_FAILURE;
    }
    
    logger = log_create("master.log", "Master", true, 
                        log_level_from_string(config_global->log_level));
    
    if (logger == NULL) {
        fprintf(stderr, "Error al crear el logger\n");
        destruir_config_master(config_global);
        return EXIT_FAILURE;
    }
    
    log_info(logger, "═══════════════════════════════════════════════");
    log_info(logger, "    MASTER REFACTORIZADO CON AGING INDIVIDUAL  ");
    log_info(logger, "═══════════════════════════════════════════════");
    log_info(logger, "Puerto de escucha: %d", config_global->puerto_escucha);
    log_info(logger, "Algoritmo: %s", config_global->algoritmo_planificacion);
    log_info(logger, "Tiempo de aging: %d ms", config_global->tiempo_aging);
    log_info(logger, "Nivel de log: %s", config_global->log_level);
    
    inicializar_estructuras_master();
    
    //   INICIAR HILO PLANIFICADOR ÚNICO
    log_info(logger, "🚀 Iniciando hilo planificador único...");
    pthread_create(&hilo_planificador, NULL, proceso_planificador, NULL);
    log_info(logger, "  Hilo planificador creado");
    
    //   YA NO HAY AGING GLOBAL - cada query tiene su propio hilo de aging
    log_info(logger, "  Sistema de aging individual por query habilitado");
    
    // Iniciar servidor
    iniciar_servidor_master();
    
    // Finalización
    log_info(logger, "Sistema Master finalizando...");
    
    sistema_activo = false;
    
    // DESPERTAR Y ESPERAR PLANIFICADOR
    despertar_planificador();
    pthread_join(hilo_planificador, NULL);
    log_info(logger, "  Hilo planificador finalizado");
    
    destruir_estructuras_master();
    destruir_config_master(config_global);
    log_destroy(logger);
    
    log_info(logger, "═══════════════════════════════════════════════");
    log_info(logger, "        MASTER FINALIZADO EXITOSAMENTE        ");
    log_info(logger, "═══════════════════════════════════════════════");
    
    return EXIT_SUCCESS;
}


// ==================== QUERY CONTROL ====================

void recibir_solicitud_query_control(int socket_qc, char** path_query, int* prioridad) {
    log_info(logger, "Recibiendo solicitud de Query Control...");
    
    uint32_t tam_path_network;
    ssize_t bytes_recv = recv(socket_qc, &tam_path_network, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv <= 0) {
        if (bytes_recv == 0) {
            log_info(logger, "Query Control cerró la conexión");
        } else {
            log_error(logger, "Error al recibir tamaño del path: %s", strerror(errno));
        }
        *path_query = NULL;
        return;
    }
    
    uint32_t tam_path = ntohl(tam_path_network);
    log_info(logger, "Tamaño del path recibido: %u bytes", tam_path);
    
    if (tam_path == 0 || tam_path > 10000) {
        log_error(logger, "Tamaño de path inválido: %u bytes", tam_path);
        *path_query = NULL;
        return;
    }
    
    *path_query = malloc(tam_path);
    bytes_recv = recv(socket_qc, *path_query, tam_path, MSG_WAITALL);
    
    if (bytes_recv <= 0) {
        log_error(logger, "Error al recibir path del paquete");
        free(*path_query);
        *path_query = NULL;
        return;
    }
    
    log_info(logger, "Path recibido: '%s'", *path_query);
    
    int prioridad_network;
    bytes_recv = recv(socket_qc, &prioridad_network, sizeof(int), MSG_WAITALL);
    
    if (bytes_recv <= 0) {
        log_error(logger, "Error al recibir prioridad");
        free(*path_query);
        *path_query = NULL;
        return;
    }
    
    *prioridad = ntohl(prioridad_network);
    log_info(logger, "Prioridad recibida: %d", *prioridad);
    log_info(logger, "Solicitud de Query Control procesada exitosamente");
}

void* atender_query_control(void* args) {
    t_args_hilo* argumentos = (t_args_hilo*)args;
    int socket_qc = argumentos->socket_cliente;
    free(argumentos);
    
    log_info(logger, "=== INICIANDO ATENCIÓN QUERY CONTROL (Socket %d) ===", socket_qc);
    
    while (sistema_activo) {
        char* path_query = NULL;
        int prioridad = 0;

        log_info(logger, "Esperando solicitud de Query Control (Socket %d)...", socket_qc);
        
        recibir_solicitud_query_control(socket_qc, &path_query, &prioridad);
        
        if (path_query == NULL) {
            log_warning(logger, "Query Control (Socket %d) envió datos inválidos o cerró conexión", socket_qc);
            
            //   CANCELAR QUERY ASOCIADA A ESTE SOCKET
            pthread_mutex_lock(&mutex_queries);
            t_query* query_asociada = NULL;
            for (int i = 0; i < list_size(lista_todas_queries); i++) {
                t_query* q = list_get(lista_todas_queries, i);
                if (q->socket_query_control == socket_qc && q->estado != QUERY_EXIT) {
                    query_asociada = q;
                    break;
                }
            }
            
            if (query_asociada != NULL) {
                log_warning(logger, "Cancelando Query %d asociada al socket desconectado", 
                           query_asociada->query_id);
                cancelar_query(query_asociada);
            }
            pthread_mutex_unlock(&mutex_queries);
            
            break;
        }

        log_info(logger, "📨 QUERY RECIBIDA - Path: %s, Prioridad: %d", path_query, prioridad);
        
        t_query* nueva_query = crear_query(path_query, prioridad, socket_qc);
        free(path_query);
        
        if (nueva_query == NULL) {
            log_error(logger, "❌ Error al crear query");
            continue;
        }
        
        log_info(logger, "Query %d creada exitosamente", nueva_query->query_id);
        
        //   SOLO AGREGAR A READY - NO PLANIFICAR DIRECTAMENTE
        agregar_query_a_ready(nueva_query);
        
        debug_mostrar_estado_queries();
    }
    
    log_info(logger, "=== FIN ATENCIÓN QUERY CONTROL (Socket %d) ===", socket_qc);
    close(socket_qc);
    return NULL;
}


// ==================== GESTIÓN DE QUERIES ====================

t_query* crear_query(char* path_query, int prioridad, int socket_qc) {
    log_info(logger, "CREAR_QUERY - Iniciando creación...");
    log_info(logger, "   - Path: '%s'", path_query);
    log_info(logger, "   - Prioridad: %d", prioridad);
    log_info(logger, "   - Socket QC: %d", socket_qc);
    
    t_query* query = malloc(sizeof(t_query));
    if (query == NULL) {
        log_error(logger, "Error al allocar memoria para query");
        return NULL;
    }
    
    query->query_id = contador_query_id++;
    query->prioridad = prioridad;
    query->prioridad_original = prioridad;
    query->path_query = strdup(path_query);
    
    if (query->path_query == NULL) {
        log_error(logger, "Error al copiar path_query");
        free(query);
        return NULL;
    }
    
    query->socket_query_control = socket_qc;
    query->worker_asignado = -1;
    query->estado = QUERY_READY;
    query->pc = 0;
    query->ciclos_en_ready = 0;
    query->cancelada = false;
    
    //   INICIALIZAR AGING INDIVIDUAL
    query->aging_activo = false;
    pthread_mutex_init(&query->mutex_aging, NULL);

    pthread_mutex_lock(&mutex_queries);
    list_add(lista_todas_queries, query);
    pthread_mutex_unlock(&mutex_queries);
    
    log_info(logger, "Query %d creada exitosamente - Path: '%s', Prioridad: %d, Worker: %d (sin asignar)", 
             query->query_id, query->path_query, query->prioridad, query->worker_asignado);
    
    logging_conexion_query_control(query);
    return query;
}


// ==================== CONTROL DE AGING ====================

void iniciar_aging_query(t_query* query) {
    if (strcmp(config_global->algoritmo_planificacion, "PRIORIDADES") != 0) {
        return;  // Solo con prioridades
    }
    
    if (config_global->tiempo_aging <= 0) {
        return;  // Aging deshabilitado
    }
    
    pthread_mutex_lock(&query->mutex_aging);
    if (!query->aging_activo) {
        query->aging_activo = true;
        pthread_create(&query->hilo_aging, NULL, proceso_aging_individual, query);
        pthread_detach(query->hilo_aging);
        log_info(logger, "🕐 Aging iniciado para Query %d", query->query_id);
    }
    pthread_mutex_unlock(&query->mutex_aging);
}

void detener_aging_query(t_query* query) {
    pthread_mutex_lock(&query->mutex_aging);
    if (query->aging_activo) {
        query->aging_activo = false;
        log_info(logger, "🕐 Aging detenido para Query %d", query->query_id);
    }
    pthread_mutex_unlock(&query->mutex_aging);
}

void agregar_query_a_ready(t_query* query) {
    log_info(logger, "📥 Agregando Query %d a READY", query->query_id);
    
    pthread_mutex_lock(&mutex_queries);
    
    bool ya_existe = false;
    for (int i = 0; i < list_size(lista_queries_ready); i++) {
        t_query* q = list_get(lista_queries_ready, i);
        if (q->query_id == query->query_id) {
            ya_existe = true;
            log_warning(logger, "Query %d ya está en READY", query->query_id);
            break;
        }
    }
    
    if (!ya_existe) {
        query->ciclos_en_ready = 0;
        query->estado = QUERY_READY;
        query->worker_asignado = -1;
        list_add(lista_queries_ready, query);
        log_info(logger, "  Query %d agregada a READY (total: %d, worker: %d)", 
                 query->query_id, list_size(lista_queries_ready), query->worker_asignado);
        
        //   INICIAR AGING INDIVIDUAL
        iniciar_aging_query(query);
    }
    
    pthread_mutex_unlock(&mutex_queries);
    
    despertar_planificador();
}

void mover_query_a_exec(t_query* query, int worker_id) {
    pthread_mutex_lock(&mutex_queries);
    
    // Remover de READY
    list_remove_element(lista_queries_ready, query);
    
    //   DETENER AGING
    detener_aging_query(query);
    
    // Agregar a EXEC
    query->estado = QUERY_EXEC;
    query->worker_asignado = worker_id;
    query->ciclos_en_ready = 0;
    list_add(lista_queries_exec, query);
    
    log_info(logger, "Query %d movida a EXEC (Worker %d). Total EXEC: %d", 
             query->query_id, worker_id, list_size(lista_queries_exec));
    
    pthread_mutex_unlock(&mutex_queries);
}

void mover_query_a_ready(t_query* query) {
    pthread_mutex_lock(&mutex_queries);
    
    // Remover de EXEC
    list_remove_element(lista_queries_exec, query);
    
    // Agregar a READY
    query->estado = QUERY_READY;
    query->worker_asignado = -1;
    query->ciclos_en_ready = 0;
    
    bool ya_existe = false;
    for (int i = 0; i < list_size(lista_queries_ready); i++) {
        t_query* q = list_get(lista_queries_ready, i);
        if (q->query_id == query->query_id) {
            ya_existe = true;
            break;
        }
    }
    
    if (!ya_existe) {
        list_add(lista_queries_ready, query);
        log_info(logger, "Query %d movida a READY (PC=%d). Total READY: %d", 
                 query->query_id, query->pc, list_size(lista_queries_ready));
        
        //   REINICIAR AGING
        iniciar_aging_query(query);
    }
    
    pthread_mutex_unlock(&mutex_queries);
}

t_query* buscar_query_por_id_unsafe(int query_id) {
    if (lista_todas_queries == NULL) return NULL;
    
    for (int i = 0; i < list_size(lista_todas_queries); i++) {
        t_query* query = list_get(lista_todas_queries, i);
        if (query != NULL && query->query_id == query_id) {
            return query;
        }
    }
    return NULL;
}

t_query* buscar_query_por_id(int query_id) {
    pthread_mutex_lock(&mutex_queries);
    t_query* query = buscar_query_por_id_unsafe(query_id);
    pthread_mutex_unlock(&mutex_queries);
    return query;
}



// ==================== GESTIÓN DE WORKERS ====================

t_worker* crear_worker(int socket_worker, int worker_id) {
    t_worker* worker = malloc(sizeof(t_worker));
    
    worker->worker_id = worker_id;  //   Usar el ID recibido
    worker->worker_id_str = NULL;
    worker->socket_worker = socket_worker;
    worker->ocupado = false;
    worker->conectado = true;
    worker->query_actual = -1;  //   Sin query asignada inicialmente
    worker->estado_desalojo = false;
    worker->esperando_contexto_desalojo = false;
    worker->pausar_lectura_socket = false;
    
    pthread_mutex_init(&worker->mutex_desalojo, NULL);
    pthread_mutex_init(&worker->mutex_estado, NULL);
    pthread_mutex_init(&worker->mutex_socket, NULL);
    
    log_info(logger, "Worker creado con ID: %d (query_actual: %d)", 
             worker->worker_id, worker->query_actual);
    
    return worker;
}

void* thread_procesar_worker(void* args) {
    t_worker* worker = (t_worker*)args;
    
    log_info(logger, "🧵 Hilo de procesamiento iniciado - Worker %d", worker->worker_id);
    
    while (true) {
        pthread_mutex_lock(&worker->mutex_estado);
        bool conectado = worker->conectado;
        pthread_mutex_unlock(&worker->mutex_estado);
        
        if (!conectado) break;
        
        // ═══ VERIFICAR SI DEBE PAUSAR LECTURA (DESALOJO) ═══
        pthread_mutex_lock(&worker->mutex_desalojo);
        bool pausado = worker->pausar_lectura_socket;
        pthread_mutex_unlock(&worker->mutex_desalojo);
        
        if (pausado) {
            usleep(1000);  // Breve espera si está pausado
            continue;
        }
        
        // ═══ RECIBIR MENSAJE ═══
        pthread_mutex_lock(&worker->mutex_socket);
        
        op_code cod_op;
        ssize_t bytes = recv(worker->socket_worker, &cod_op, sizeof(op_code), MSG_WAITALL);
        
        pthread_mutex_unlock(&worker->mutex_socket);
        
        if (bytes <= 0) {
            if (bytes == 0) {
                log_info(logger, "Worker %d cerró conexión", worker->worker_id);
            } else {
                log_error(logger, "Worker %d: error recv(): %s", 
                         worker->worker_id, strerror(errno));
            }
            
            pthread_mutex_lock(&worker->mutex_estado);
            worker->conectado = false;
            pthread_mutex_unlock(&worker->mutex_estado);
            
            manejar_desconexion_worker_inmediata(worker);
            break;
        }
        
        log_debug(logger, "Worker %d - Mensaje: %d", worker->worker_id, cod_op);
        
        // ═══ PROCESAR MENSAJE SEGÚN TIPO ═══
        switch (cod_op) {
            case CONTEXTO_DESALOJO: {
                pthread_mutex_lock(&worker->mutex_socket);
                
                uint32_t pc_network;
                bytes = recv(worker->socket_worker, &pc_network, sizeof(uint32_t), MSG_WAITALL);
                
                pthread_mutex_unlock(&worker->mutex_socket);
                
                if (bytes == sizeof(uint32_t)) {
                    uint32_t pc = ntohl(pc_network);
                    notificar_contexto_recibido(worker, pc);
                    
                    // Liberar worker
                    worker_liberar(worker);
                } else {
                    log_error(logger, "Error al recibir PC de desalojo");
                }
                break;
            }
            
            case RESULTADO_READ:
                procesar_resultado_read(worker);
                break;
                
            case END:
                procesar_end_worker(worker);
                break;
                
            case ERROR_EJECUCION:
                procesar_error_worker(worker);
                break;
                
            case MENSAJE_LECTURA:
                procesar_mensaje_lectura(worker);
                break;
                
            default:
                log_warning(logger, "Worker %d: mensaje desconocido %d", 
                           worker->worker_id, cod_op);
                break;
        }
    }
    
    log_info(logger, "🧵 Hilo de procesamiento finalizado - Worker %d", worker->worker_id);
    return NULL;
}

void* atender_worker(void* args) {
    t_args_hilo* argumentos = (t_args_hilo*)args;
    int socket_worker = argumentos->socket_cliente;
    free(argumentos);
    
    //   RECIBIR EL ID DEL WORKER
    char* worker_id_str = NULL;
    int worker_id = -1;
    
    uint32_t tam_id_network;
    ssize_t bytes_recv = recv(socket_worker, &tam_id_network, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv > 0) {
        uint32_t tam_id = ntohl(tam_id_network);
        
        if (tam_id > 0 && tam_id < 1024) {
            worker_id_str = malloc(tam_id);
            bytes_recv = recv(socket_worker, worker_id_str, tam_id, MSG_WAITALL);
            
            if (bytes_recv > 0) {
                if (worker_id_str[tam_id - 1] != '\0') {
                    char* temp = realloc(worker_id_str, tam_id + 1);
                    if (temp) {
                        worker_id_str = temp;
                        worker_id_str[tam_id] = '\0';
                    }
                }
                
                //   CONVERTIR STRING A INT PARA USAR COMO ID
                worker_id = atoi(worker_id_str);
                
                if (worker_id <= 0) {
                    log_warning(logger, "ID de worker inválido: '%s', usando ID secuencial", worker_id_str);
                    worker_id = -1;
                }
                
                log_info(logger, "Worker identificado con ID string: '%s' -> ID numérico: %d", 
                         worker_id_str, worker_id);
            } else {
                free(worker_id_str);
                worker_id_str = NULL;
            }
        }
    }
    
    //   SI NO SE RECIBIÓ ID VÁLIDO, GENERAR UNO SECUENCIAL
    if (worker_id == -1) {
        pthread_mutex_lock(&mutex_workers);
        
        // Buscar el mayor ID existente
        int max_id = 0;
        for (int i = 0; i < list_size(lista_workers); i++) {
            t_worker* w = list_get(lista_workers, i);
            if (w->worker_id > max_id) {
                max_id = w->worker_id;
            }
        }
        worker_id = max_id + 1;
        
        pthread_mutex_unlock(&mutex_workers);
        
        log_info(logger, "Usando ID secuencial generado: %d", worker_id);
    }

    // Enviar confirmación
    op_code cod_op_confirmacion = CONFIRMATION;
    if (send(socket_worker, &cod_op_confirmacion, sizeof(op_code), MSG_NOSIGNAL) <= 0) {
        log_warning(logger, "Error al enviar confirmación al Worker");
        close(socket_worker);
        if (worker_id_str) free(worker_id_str);
        return NULL;
    }
    
    log_info(logger, "Confirmación enviada al Worker %d", worker_id);

    //   CREAR WORKER CON EL ID RECIBIDO/GENERADO
    t_worker* worker = crear_worker(socket_worker, worker_id);
    
    if (worker_id_str != NULL) {
        worker->worker_id_str = worker_id_str;
    }

    agregar_worker(worker);
    logging_conexion_worker(worker);
    
    //   DESPERTAR PLANIFICADOR al conectar nuevo worker
    log_info(logger, "🔄 Worker %d conectado - Despertando planificador", worker->worker_id);
    despertar_planificador();
    
    // Procesar mensajes
    procesar_mensajes_worker(worker);

    log_info(logger, "Hilo de Worker %d terminando", worker->worker_id);
    return NULL;
}

void* atender_worker_mejorado(void* args) {
    t_args_hilo* argumentos = (t_args_hilo*)args;
    int socket_worker = argumentos->socket_cliente;
    free(argumentos);
    
    //   RECIBIR EL ID DEL WORKER
    char* worker_id_str = NULL;
    int worker_id = -1;
    
    uint32_t tam_id_network;
    ssize_t bytes_recv = recv(socket_worker, &tam_id_network, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv > 0) {
        uint32_t tam_id = ntohl(tam_id_network);
        
        if (tam_id > 0 && tam_id < 1024) {
            worker_id_str = malloc(tam_id);
            bytes_recv = recv(socket_worker, worker_id_str, tam_id, MSG_WAITALL);
            
            if (bytes_recv > 0) {
                if (worker_id_str[tam_id - 1] != '\0') {
                    char* temp = realloc(worker_id_str, tam_id + 1);
                    if (temp) {
                        worker_id_str = temp;
                        worker_id_str[tam_id] = '\0';
                    }
                }
                
                //   CONVERTIR STRING A INT PARA USAR COMO ID
                worker_id = atoi(worker_id_str);
                
                if (worker_id <= 0) {
                    log_warning(logger, "ID de worker inválido: '%s', usando ID secuencial", worker_id_str);
                    worker_id = -1;
                }
                
                log_info(logger, "Worker identificado con ID string: '%s' -> ID numérico: %d", 
                         worker_id_str, worker_id);
            } else {
                free(worker_id_str);
                worker_id_str = NULL;
            }
        }
    }
    
    //   SI NO SE RECIBIÓ ID VÁLIDO, GENERAR UNO SECUENCIAL
    if (worker_id == -1) {
        pthread_mutex_lock(&mutex_workers);
        
        // Buscar el mayor ID existente
        int max_id = 0;
        for (int i = 0; i < list_size(lista_workers); i++) {
            t_worker* w = list_get(lista_workers, i);
            if (w->worker_id > max_id) {
                max_id = w->worker_id;
            }
        }
        worker_id = max_id + 1;
        
        pthread_mutex_unlock(&mutex_workers);
        
        log_info(logger, "Usando ID secuencial generado: %d", worker_id);
    }

    // Enviar confirmación
    op_code cod_op_confirmacion = CONFIRMATION;
    if (send(socket_worker, &cod_op_confirmacion, sizeof(op_code), MSG_NOSIGNAL) <= 0) {
        log_warning(logger, "Error al enviar confirmación al Worker");
        close(socket_worker);
        if (worker_id_str) free(worker_id_str);
        return NULL;
    }
    
    log_info(logger, "Confirmación enviada al Worker %d", worker_id);

    
    // ═══ CREAR WORKER CON ESTRUCTURA MEJORADA ═══
    t_worker* worker = crear_worker(socket_worker, worker_id);
    
    if (!worker) {
        log_error(logger, "Error al crear worker");
        close(socket_worker);
        return NULL;
    }
    
    // Enviar confirmación
    op_code confirmacion = CONFIRMATION;
    send(socket_worker, &confirmacion, sizeof(op_code), MSG_NOSIGNAL);
    
    // Agregar a lista global (con lock)
    lock_lista_workers();
    list_add(lista_workers, worker);
    unlock_lista_workers();
    
    logging_conexion_worker(worker);
    despertar_planificador();
    
    // ═══ CREAR HILO DEDICADO PARA ESTE WORKER ═══
    if (pthread_create(&worker->hilo_procesador, NULL, thread_procesar_worker, worker) != 0) {
        log_error(logger, "Error al crear hilo de procesamiento");
        destruir_worker_mejorado(worker);
        return NULL;
    }
    
    log_info(logger, "✅ Worker %d con hilo dedicado iniciado", worker_id);
    
    pthread_join(worker->hilo_procesador, NULL);
    
    log_info(logger, "Worker %d finalizado", worker_id);
    return NULL;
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

void procesar_end_worker(t_worker* worker) {
    log_info(logger, "═══════════════════════════════════════════════");
    log_info(logger, "📨 Worker %d envió END", worker->worker_id);
    
    pthread_mutex_lock(&mutex_queries);
    pthread_mutex_lock(&mutex_workers);
    
    int query_id_finalizada = worker->query_actual;
    
    if (!worker->ocupado || query_id_finalizada == -1) {
        log_info(logger, "Worker %d envió END sin query activa", worker->worker_id);
        pthread_mutex_unlock(&mutex_workers);
        pthread_mutex_unlock(&mutex_queries);
        return;
    }
    
    //   LIBERAR WORKER
    worker->ocupado = false;
    worker->query_actual = -1;
    log_info(logger, "  Worker %d marcado como LIBRE (query_actual: %d)", 
             worker->worker_id, worker->query_actual);
    
    // Buscar y finalizar query
    t_query* query = buscar_query_por_id_unsafe(query_id_finalizada);
    
    if (query != NULL) {
        log_info(logger, "Query %d encontrada, finalizando (estaba en Worker %d)...", 
                 query->query_id, query->worker_asignado);
        
        logging_finalizacion_query(query->query_id, worker->worker_id);
        
        //   REMOVER DE LISTA EXEC
        list_remove_element(lista_queries_exec, query);
        
        //   DETENER AGING (por si acaso)
        detener_aging_query(query);
        
        query->estado = QUERY_EXIT;
        query->worker_asignado = -1;
        
        list_remove_element(lista_queries_ready, query);
        
        if (query->socket_query_control != -1) {
            pthread_mutex_unlock(&mutex_workers);
            pthread_mutex_unlock(&mutex_queries);
            
            enviar_finalizacion_a_query_control(query->socket_query_control, 
                                               "Query finalizada exitosamente");
            
            pthread_mutex_lock(&mutex_queries);
            pthread_mutex_lock(&mutex_workers);
        }
        
        log_info(logger, "  Query %d finalizada exitosamente", query->query_id);
    } else {
        log_warning(logger, "Query %d no encontrada", query_id_finalizada);
    }
    
    int queries_pendientes = list_size(lista_queries_ready);
    int workers_libres = 0;
    
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* w = list_get(lista_workers, i);
        if (w->conectado && !w->ocupado) workers_libres++;
    }
    
    log_info(logger, "Estado post-END: %d queries en READY, %d workers libres", 
             queries_pendientes, workers_libres);
    
    pthread_mutex_unlock(&mutex_workers);
    pthread_mutex_unlock(&mutex_queries);
    
    //   DESPERTAR PLANIFICADOR
    if (queries_pendientes > 0 && workers_libres > 0) {
        log_info(logger, "🔄 Despertando planificador tras END...");
        despertar_planificador();
    }
    
    log_info(logger, "═══════════════════════════════════════════════");
}

void manejar_desconexion_worker_inmediata(t_worker* worker) {
    log_warning(logger, "════════════════════════════════════════════════════════");
    log_warning(logger, "⚠️ DESCONEXIÓN DETECTADA - Worker %d", worker->worker_id);
    log_warning(logger, "════════════════════════════════════════════════════════");
    
    int query_actual = worker->query_actual;
    bool tenia_query = worker->ocupado && query_actual != -1;
    
    worker->conectado = false;
    worker->ocupado = false;
    
    if (tenia_query) {
        log_warning(logger, "Worker %d estaba ejecutando Query %d", 
                   worker->worker_id, query_actual);
        
        pthread_mutex_lock(&mutex_queries);
        t_query* query = buscar_query_por_id_unsafe(query_actual);
        
        if (query != NULL && query->estado == QUERY_EXEC) {
            log_warning(logger, "⏪ Devolviendo Query %d a READY (estaba en Worker %d)",
                       query->query_id, query->worker_asignado);
            
            query->pc = 0;
            
            pthread_mutex_unlock(&mutex_queries);
            
            //   MOVER DE EXEC A READY (reinicia aging)
            mover_query_a_ready(query);
        } else {
            pthread_mutex_unlock(&mutex_queries);
        }
    }
    
    worker->query_actual = -1;
    logging_desconexion_worker(worker, query_actual);
    
    pthread_mutex_lock(&mutex_workers);
    int workers_activos = 0;
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* w = list_get(lista_workers, i);
        if (w->conectado) workers_activos++;
    }
    pthread_mutex_unlock(&mutex_workers);
    
    log_warning(logger, "Workers activos restantes: %d", workers_activos);
    
    pthread_mutex_lock(&mutex_queries);
    int queries_pendientes = list_size(lista_queries_ready);
    pthread_mutex_unlock(&mutex_queries);
    
    //   DESPERTAR PLANIFICADOR
    if (queries_pendientes > 0 && workers_activos > 0) {
        log_warning(logger, "🔄 Despertando planificador tras desconexión");
        despertar_planificador();
    }
    
    log_warning(logger, "════════════════════════════════════════════════════════");
}

// ==================== COMUNICACIÓN ====================

void enviar_query_a_ejecutar(t_worker* worker, t_query* query) {
    log_info(logger, "ENVIANDO Query %d AL Worker %d", query->query_id, worker->worker_id);
    log_info(logger, "   Estado antes: query->worker_asignado = %d", query->worker_asignado);

    t_paquete* paquete = crear_paquete(EJECUTAR_QUERY, logger);
    
    if (paquete == NULL) {
        log_error(logger, "Error al crear paquete para enviar query al worker");
        return;
    }

    agregar_a_paquete(paquete, &query->query_id, sizeof(int));
    agregar_a_paquete(paquete, &query->pc, sizeof(int));
    
    uint32_t tam_path = strlen(query->path_query) + 1;
    agregar_a_paquete(paquete, &tam_path, sizeof(uint32_t));
    agregar_a_paquete(paquete, query->path_query, tam_path);
    
    enviar_paquete(paquete, worker->socket_worker);
    
    log_info(logger, "  Query %d enviada a Worker %d exitosamente", 
             query->query_id, worker->worker_id);
    log_info(logger, "   Estado después: query->worker_asignado = %d", query->worker_asignado);

    eliminar_paquete(paquete);
}


// ==================== DESALOJO Y CONTEXTO ====================

void logging_desalojo(int query_id, int worker_id, int pc_recuperado, const char* motivo) {
    log_warning(logger, 
                "[DESALOJO] Query %d desalojada de Worker %d. Motivo: %s. Contexto guardado: PC=%d.",
                query_id, 
                worker_id, 
                motivo,
                pc_recuperado);
}

void notificar_contexto_recibido(t_worker* worker, uint32_t pc) {
    pthread_mutex_lock(&worker->mutex_desalojo);
    
    if (worker->esperando_contexto_desalojo) {
        worker->pc_desalojo = pc;
        worker->contexto_recibido = true;
        
        pthread_cond_signal(&worker->cond_desalojo);
        
        log_info(logger, "📥 Contexto notificado - PC=%u (Worker %d)", 
                 pc, worker->worker_id);
    } else {
        log_warning(logger, "Contexto recibido sin desalojo pendiente (Worker %d)", 
                   worker->worker_id);
    }
    
    pthread_mutex_unlock(&worker->mutex_desalojo);
}

// ==================== OPERACIONES THREAD-SAFE POR WORKER ====================

bool worker_marcar_ocupado(t_worker* worker, int query_id) {
    pthread_mutex_lock(&worker->mutex_estado);
    
    if (worker->ocupado || !worker->conectado || worker->estado_desalojo) {
        pthread_mutex_unlock(&worker->mutex_estado);
        return false;
    }
    
    worker->ocupado = true;
    worker->query_actual = query_id;
    
    pthread_mutex_unlock(&worker->mutex_estado);
    
    log_debug(logger, "Worker %d marcado como OCUPADO (Query %d)", 
              worker->worker_id, query_id);
    return true;
}

void worker_liberar(t_worker* worker) {
    pthread_mutex_lock(&worker->mutex_estado);
    
    worker->ocupado = false;
    worker->query_actual = -1;
    
    pthread_mutex_unlock(&worker->mutex_estado);
    
    log_debug(logger, "Worker %d marcado como LIBRE", worker->worker_id);
}

bool worker_esta_disponible(t_worker* worker) {
    pthread_mutex_lock(&worker->mutex_estado);
    
    bool disponible = worker->conectado && 
                     !worker->ocupado && 
                     !worker->estado_desalojo;
    
    pthread_mutex_unlock(&worker->mutex_estado);
    
    return disponible;
}

int desalojar_worker_seguro(t_worker* worker, const char* motivo) {
    log_info(logger, "════════════════════════════════════════════════");
    log_info(logger, "🔄 DESALOJO SEGURO - Worker %d | Motivo: %s", 
             worker->worker_id, motivo);
    log_info(logger, "════════════════════════════════════════════════");
    
    // ═══ FASE 1: MARCAR DESALOJO ═══
    pthread_mutex_lock(&worker->mutex_desalojo);
    
    if (worker->estado_desalojo) {
        pthread_mutex_unlock(&worker->mutex_desalojo);
        log_warning(logger, "Worker %d ya está en desalojo", worker->worker_id);
        return -1;
    }
    
    worker->estado_desalojo = true;
    worker->esperando_contexto_desalojo = true;
    worker->contexto_recibido = false;
    
    int query_id = worker->query_actual;
    log_info(logger, "  Desalojando Query %d del Worker %d", query_id, worker->worker_id);
    
    // ═══ FASE 2: ENVIAR SEÑAL DE DESALOJO ═══
    pthread_mutex_lock(&worker->mutex_socket);
    
    op_code cod_op = DESALOJAR_QUERY;
    ssize_t bytes = send(worker->socket_worker, &cod_op, sizeof(op_code), MSG_NOSIGNAL);
    
    pthread_mutex_unlock(&worker->mutex_socket);
    
    if (bytes <= 0) {
        log_error(logger, "❌ Error al enviar DESALOJAR_QUERY: %s", strerror(errno));
        
        pthread_mutex_lock(&worker->mutex_estado);
        worker->conectado = false;
        pthread_mutex_unlock(&worker->mutex_estado);
        
        worker->estado_desalojo = false;
        worker->esperando_contexto_desalojo = false;
        pthread_mutex_unlock(&worker->mutex_desalojo);
        
        return -1;
    }
    
    log_info(logger, "📤 DESALOJAR_QUERY enviado - Esperando contexto...");
    
    // ═══ FASE 3: ESPERAR CONTEXTO CON CONDITION VARIABLE ═══
    while (!worker->contexto_recibido && worker->estado_desalojo) {
        pthread_cond_wait(&worker->cond_desalojo, &worker->mutex_desalojo);
    }
    
    // ═══ FASE 4: VERIFICAR RESULTADO ═══
    bool exito = worker->contexto_recibido;
    uint32_t pc = worker->pc_desalojo;
    
    // Limpiar estado
    worker->estado_desalojo = false;
    worker->esperando_contexto_desalojo = false;
    worker->contexto_recibido = false;
    
    pthread_mutex_unlock(&worker->mutex_desalojo);
    
    if (exito) {
        log_info(logger, "✅ Contexto recibido - PC=%u", pc);
        log_info(logger, "════════════════════════════════════════════════");
        return pc;
    } else {
        log_error(logger, "❌ Desalojo falló");
        log_info(logger, "════════════════════════════════════════════════");
        return -1;
    }
}


// ==================== PROCESAMIENTO DE MENSAJES ====================

void procesar_mensaje_lectura(t_worker* worker) {
    t_list* elementos = recibir_paquete(logger, worker->socket_worker);
    
    if (elementos == NULL || list_size(elementos) == 0) {
        log_error(logger, "Error al recibir paquete MENSAJE_LECTURA del Worker %d", 
                 worker->worker_id);
        if (elementos) list_destroy_and_destroy_elements(elementos, free);
        return;
    }
    
    uint32_t query_id_notif;
    void* elem = list_get(elementos, 0);
    memcpy(&query_id_notif, elem, sizeof(uint32_t));
    
    log_info(logger, "Worker %d notifica inicio de operación READ - Query %u", 
             worker->worker_id, query_id_notif);
    
    list_destroy_and_destroy_elements(elementos, free);
}

void procesar_resultado_read(t_worker* worker) {
    log_info(logger, "Procesando resultado de READ del Worker %d", worker->worker_id);
    
    t_list* elementos = recibir_paquete(logger, worker->socket_worker);
    
    if (elementos == NULL) {
        log_error(logger, "❌ Error al recibir paquete de RESULTADO_READ del Worker %d", 
                 worker->worker_id);
        return;
    }
    
    uint32_t query_id_recibido;
    void* elem0 = list_get(elementos, 0);
    if (elem0 == NULL) {
        log_error(logger, "❌ Elemento 0 (query_id) es NULL");
        list_destroy_and_destroy_elements(elementos, free);
        return;
    }
    memcpy(&query_id_recibido, elem0, sizeof(uint32_t));
    
    char* file_tag_orig = (char*)list_get(elementos, 1);
    if (file_tag_orig == NULL) {
        log_error(logger, "❌ Elemento 1 (file_tag) es NULL");
        list_destroy_and_destroy_elements(elementos, free);
        return;
    }
    char* file_tag = strdup(file_tag_orig);
    
    uint32_t size_datos;
    void* elem2 = list_get(elementos, 2);
    if (elem2 == NULL) {
        log_error(logger, "❌ Elemento 2 (size_datos) es NULL");
        free(file_tag);
        list_destroy_and_destroy_elements(elementos, free);
        return;
    }
    memcpy(&size_datos, elem2, sizeof(uint32_t));
    
    char* datos_leidos_orig = (char*)list_get(elementos, 3);
    if (datos_leidos_orig == NULL && size_datos > 0) {
        log_error(logger, "❌ Elemento 3 (datos) es NULL pero size=%u", size_datos);
        free(file_tag);
        list_destroy_and_destroy_elements(elementos, free);
        return;
    }
    
    char* datos_copia = malloc(size_datos + 1);
    if (size_datos > 0) {
        memcpy(datos_copia, datos_leidos_orig, size_datos);
    }
    datos_copia[size_datos] = '\0';
    
    list_destroy_and_destroy_elements(elementos, free);
    
    logging_envio_lectura(query_id_recibido, worker->worker_id);
    mostrar_resultado_read_consola(query_id_recibido, worker->worker_id, 
                                  file_tag, size_datos, datos_copia);
    
    log_info(logger, "✓ READ completado - Query %u | Worker %d | File: %s | Tamaño: %u bytes", 
             query_id_recibido, worker->worker_id, file_tag, size_datos);
    
    free(datos_copia);
    free(file_tag);
}

void procesar_error_worker(t_worker* worker) {
    log_info(logger, "Procesando error del Worker %d", worker->worker_id);
    
    t_list* elementos = recibir_paquete(logger, worker->socket_worker);
    
    if (elementos == NULL || list_size(elementos) == 0) {
        log_error(logger, "Error al recibir paquete de error del Worker %d", 
                 worker->worker_id);
        if (elementos) list_destroy_and_destroy_elements(elementos, free);
        return;
    }
    
    char* mensaje_error = NULL;
    if (list_size(elementos) > 0) {
        void* elem = list_get(elementos, 0);
        mensaje_error = strdup((char*)elem);
    } else {
        mensaje_error = strdup("Error desconocido");
    }
    
    log_error(logger, "Error del Worker %d: %s", worker->worker_id, mensaje_error);
    
    pthread_mutex_lock(&mutex_queries);
    t_query* query = buscar_query_por_id(worker->query_actual);
    
    if (query != NULL) {
        log_error(logger, "Error en ejecución de Query %d (Worker %d): %s", 
                 query->query_id, query->worker_asignado, mensaje_error);
        
        query->estado = QUERY_EXIT;
        query->worker_asignado = -1;  //   Desvincular
        
        if (query->socket_query_control != -1) {
            enviar_finalizacion_a_query_control(query->socket_query_control, 
                                               mensaje_error);
        }
        
        list_remove_element(lista_queries_ready, query);
        
        logging_finalizacion_query(query->query_id, worker->worker_id);
    } else {
        log_error(logger, "No se encontró query para error del Worker %d", 
                 worker->worker_id);
    }
    
    pthread_mutex_unlock(&mutex_queries);
    
    worker->ocupado = false;
    worker->query_actual = -1;  //   Liberar
    
    free(mensaje_error);
    list_destroy_and_destroy_elements(elementos, free);
    
    //   DESPERTAR PLANIFICADOR
    despertar_planificador();
}

void procesar_mensajes_worker(t_worker* worker) {
    bool seguir_procesando = true;
    
    log_info(logger, "Iniciando procesamiento de mensajes del Worker %d", 
             worker->worker_id);
    
    while (seguir_procesando && worker->conectado) {
        
        pthread_mutex_lock(&worker->mutex_socket);

        if (worker->pausar_lectura_socket) {
            pthread_mutex_unlock(&worker->mutex_socket);
            usleep(1000);
            continue;
        }

        op_code cod_op;
        ssize_t bytes = recv(worker->socket_worker, &cod_op, sizeof(op_code), MSG_WAITALL);

        pthread_mutex_unlock(&worker->mutex_socket);
        
        if (bytes <= 0) {
            if (bytes == 0) {
                log_warning(logger, "Worker %d cerró la conexión limpiamente", 
                           worker->worker_id);
            } else {
                log_error(logger, "Worker %d: error en recv(): %s", 
                         worker->worker_id, strerror(errno));
            }
            manejar_desconexion_worker_inmediata(worker);
            break;
        }

        if (cod_op == 0 || cod_op > 500) {
            log_error(logger, "Código de operación inválido del Worker %d: %d", 
                     worker->worker_id, cod_op);
            continue;
        }
        
        log_debug(logger, "Worker %d - Recibido cod_op: %d", worker->worker_id, cod_op);
        
        switch (cod_op) {
            case MENSAJE_LECTURA:
                procesar_mensaje_lectura(worker);
                break;
                
            case RESULTADO_READ:
                procesar_resultado_read(worker);
                break;
                
            case QUERY_FINALIZADA:
                procesar_finalizacion_worker(worker);
                break;
                
            case ERROR_EJECUCION:
                procesar_error_worker(worker);
                break;

            case END:
                procesar_end_worker(worker);
                break;
                
            default:
                log_warning(logger, "Código de operación no manejado del Worker %d: %d", 
                           worker->worker_id, cod_op);
                break;
        }
    }
    
    log_info(logger, "Finalizando procesamiento de mensajes del Worker %d", 
             worker->worker_id);
}

// ==================== UTILIDADES ====================

void debug_mostrar_estado_queries(void) {
    log_info(logger, "=== DEBUG: ESTADO COMPLETO DE QUERIES ===");
    log_info(logger, "Queries en READY: %d", list_size(lista_queries_ready));
    log_info(logger, "Queries totales: %d", list_size(lista_todas_queries));
    
    if (list_size(lista_queries_ready) > 0) {
        log_info(logger, "--- QUERIES EN READY ---");
        for (int i = 0; i < list_size(lista_queries_ready); i++) {
            t_query* q = list_get(lista_queries_ready, i);
            log_info(logger, "  [%d] Query %d: path='%s', prioridad=%d, estado=%d, worker=%d", 
                     i, q->query_id, q->path_query, q->prioridad, q->estado, 
                     q->worker_asignado);
        }
    }
    
    if (list_size(lista_todas_queries) > 0) {
        log_info(logger, "--- TODAS LAS QUERIES ---");
        for (int i = 0; i < list_size(lista_todas_queries); i++) {
            t_query* q = list_get(lista_todas_queries, i);
            log_info(logger, "  [%d] Query %d: path='%s', prioridad=%d, estado=%d, worker=%d", 
                     i, q->query_id, q->path_query, q->prioridad, q->estado, 
                     q->worker_asignado);
        }
    }
    
    log_info(logger, "=== FIN DEBUG ===");
}

void actualizar_prioridad_query(t_query* query, int nueva_prioridad) {
    int prioridad_anterior = query->prioridad;
    query->prioridad = nueva_prioridad;
    
    logging_cambio_prioridad(query->query_id, prioridad_anterior, nueva_prioridad);
}

void eliminar_worker(t_worker* worker) {
    if (worker != NULL) {
        if (worker->worker_id_str != NULL) {
            free(worker->worker_id_str);
        }
        
        pthread_mutex_destroy(&worker->mutex_desalojo);
        pthread_mutex_destroy(&worker->mutex_socket);
        
        close(worker->socket_worker);
        free(worker);
    }
}

void destruir_worker_mejorado(t_worker* worker) {
    if (!worker) return;
    
    pthread_mutex_destroy(&worker->mutex_estado);
    pthread_mutex_destroy(&worker->mutex_socket);
    pthread_mutex_destroy(&worker->mutex_desalojo);
    pthread_cond_destroy(&worker->cond_desalojo);  // ← NUEVO
    
    if (worker->worker_id_str) free(worker->worker_id_str);
    close(worker->socket_worker);
    free(worker);
}

void eliminar_query(t_query* query) {
    if (query != NULL) {
        if (query->path_query != NULL) {
            free(query->path_query);
        }
        free(query);
    }
}

void agregar_worker(t_worker* worker) {
    LOCK_WORKERS();
    list_add(lista_workers, worker);
    
    log_info(logger, "## Worker %d agregado - Total Workers: %d", 
             worker->worker_id, list_size(lista_workers));
    
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* w = list_get(lista_workers, i);
        log_debug(logger, "   - Worker %d: socket=%d, conectado=%d, ocupado=%d, query=%d", 
                 w->worker_id, w->socket_worker, w->conectado, w->ocupado, 
                 w->query_actual);
    }
    
    UNLOCK_WORKERS();
}

void procesar_finalizacion_worker(t_worker* worker) {
    log_info(logger, "Procesando finalización de query del Worker %d", 
             worker->worker_id);
    
    pthread_mutex_lock(&mutex_queries);
    t_query* query = buscar_query_por_id(worker->query_actual);
    
    if (!worker->ocupado) {
        log_info(logger, "Worker %d ya está libre, ignorando QUERY_FINALIZADA", 
                worker->worker_id);
        pthread_mutex_unlock(&mutex_queries);
        return;
    }
    
    if (query != NULL && !query->cancelada) {
        enviar_ok(worker->socket_worker);
        
        finalizar_query(query, "Query ejecutada correctamente");
        
        log_info(logger, "Query %d finalizada exitosamente (estaba en Worker %d)", 
                query->query_id, query->worker_asignado);
    } else {
        log_warning(logger, "No se pudo finalizar query - no encontrada o cancelada");
        int error = htonl(OP_ERROR);
        send(worker->socket_worker, &error, sizeof(int), MSG_NOSIGNAL);
    }
    
    pthread_mutex_unlock(&mutex_queries);
    
    worker->ocupado = false;
    worker->query_actual = -1;
    
    //   DESPERTAR PLANIFICADOR
    despertar_planificador();
}

void finalizar_query(t_query* query, const char* motivo) {
    query->estado = QUERY_EXIT;
    query->worker_asignado = -1;  //   Desvincular worker
    
    if (query->socket_query_control != -1) {
        struct stat socket_stat;
        if (fstat(query->socket_query_control, &socket_stat) == 0) {
            enviar_finalizacion_a_query_control(query->socket_query_control, motivo);
            log_info(logger, "Finalización enviada a Query Control para query %d: %s", 
                     query->query_id, motivo);
        } else {
            log_info(logger, "Query Control desconectado, no se envía finalización para query %d", 
                     query->query_id);
        }
    }
    
    log_info(logger, "Query %d finalizada (worker_asignado: %d)", 
             query->query_id, query->worker_asignado);
}

void enviar_finalizacion_a_query_control(int socket_qc, const char* motivo) {
    op_code cod_op = QUERY_FINALIZADA;
    send(socket_qc, &cod_op, sizeof(op_code), MSG_NOSIGNAL);
    
    uint32_t tam_motivo = strlen(motivo);
    send(socket_qc, &tam_motivo, sizeof(uint32_t), MSG_NOSIGNAL);
    send(socket_qc, motivo, tam_motivo, MSG_NOSIGNAL);
}



// ==================== CONFIGURACIÓN ====================

t_config_master* cargar_configuracion_master(char* path_config) {
    FILE* test_file = fopen(path_config, "r");
    if (test_file != NULL) {
        fclose(test_file);
        printf("Archivo encontrado en: %s\n", path_config);
    } else {
        char path_alternativo[1024];
        snprintf(path_alternativo, sizeof(path_alternativo), "../%s", path_config);
        
        test_file = fopen(path_alternativo, "r");
        if (test_file != NULL) {
            fclose(test_file);
            printf("Archivo encontrado en: %s\n", path_alternativo);
            path_config = path_alternativo;
        } else {
            fprintf(stderr, "Error: No se puede encontrar el archivo '%s'\n", path_config);
            fprintf(stderr, "También se buscó en: %s\n", path_alternativo);
            return NULL;
        }
    }
    
    t_config* config = config_create(path_config);
    
    if (config == NULL) {
        fprintf(stderr, "Error: No se pudo abrir el archivo de configuración: %s\n", 
                path_config);
        return NULL;
    }

    printf("Archivo de configuración cargado exitosamente: %s\n", path_config);
    
    t_config_master* config_master = malloc(sizeof(t_config_master));
    
    if (!config_has_property(config, "PUERTO_ESCUCHA")) {
        fprintf(stderr, "Error: Falta la propiedad PUERTO_ESCUCHA en el archivo de configuración\n");
        free(config_master);
        config_destroy(config);
        return NULL;
    }
    config_master->puerto_escucha = config_get_int_value(config, "PUERTO_ESCUCHA");
    printf("PUERTO_ESCUCHA: %d\n", config_master->puerto_escucha);
    
    if (!config_has_property(config, "ALGORITMO_PLANIFICACION")) {
        fprintf(stderr, "Error: Falta la propiedad ALGORITMO_PLANIFICACION\n");
        free(config_master);
        config_destroy(config);
        return NULL;
    }
    config_master->algoritmo_planificacion = strdup(config_get_string_value(config, "ALGORITMO_PLANIFICACION"));
    printf("ALGORITMO_PLANIFICACION: %s\n", config_master->algoritmo_planificacion);
    
    if (!config_has_property(config, "TIEMPO_AGING")) {
        fprintf(stderr, "Error: Falta la propiedad TIEMPO_AGING\n");
        free(config_master->algoritmo_planificacion);
        free(config_master);
        config_destroy(config);
        return NULL;
    }
    config_master->tiempo_aging = config_get_int_value(config, "TIEMPO_AGING");
    printf("TIEMPO_AGING: %d ms\n", config_master->tiempo_aging);
    
    if (!config_has_property(config, "LOG_LEVEL")) {
        fprintf(stderr, "Error: Falta la propiedad LOG_LEVEL\n");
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

// ==================== LOGGING ====================

void logging_conexion_query_control(t_query* query) {
    pthread_mutex_lock(&mutex_workers);
    int cantidad_workers = list_size(lista_workers);
    pthread_mutex_unlock(&mutex_workers);
    
    log_info(logger, "## Se conecta un Query Control para ejecutar la Query %s con prioridad %d - Id asignado: %d. Nivel multiprocesamiento %d",
             query->path_query, query->prioridad, query->query_id, cantidad_workers);
}

void logging_conexion_worker(t_worker* worker) {
    pthread_mutex_lock(&mutex_workers);
    int cantidad_workers = list_size(lista_workers);
    pthread_mutex_unlock(&mutex_workers);
    
    log_info(logger, "## Se conecta el Worker %d - Cantidad total de Workers: %d",
             worker->worker_id, cantidad_workers);
}

void logging_desconexion_query_control(t_query* query) {
    pthread_mutex_lock(&mutex_workers);
    int cantidad_workers = list_size(lista_workers);
    pthread_mutex_unlock(&mutex_workers);
    
    log_info(logger, "## Se desconecta un Query Control. Se finaliza la Query %d con prioridad %d. Nivel multiprocesamiento %d",
             query->query_id, query->prioridad, cantidad_workers);
}

void logging_desconexion_worker(t_worker* worker, int query_id) {
    pthread_mutex_lock(&mutex_workers);
    int cantidad_workers = list_size(lista_workers);
    pthread_mutex_unlock(&mutex_workers);
    
    if (query_id != -1) {
        log_info(logger, "## Se desconecta el Worker %d - Se finaliza la Query %d - Cantidad total de Workers: %d",
                 worker->worker_id, query_id, cantidad_workers);
    } else {
        log_info(logger, "## Se desconecta el Worker %d - Cantidad total de Workers: %d",
                 worker->worker_id, cantidad_workers);
    }
}

void logging_envio_query(t_query* query, int worker_id) {
    printf("\n");
    printf("════════════════════════════════════════════════\n");
    printf("            QUERY ENVIADA A WORKER              \n");
    printf("════════════════════════════════════════════════\n");
    printf(" Query ID:      %-31d \n", query->query_id);
    printf(" Worker ID:     %-31d \n", worker_id);
    printf(" Prioridad:     %-31d \n", query->prioridad);
    printf(" Estado:        %-31s \n", "READY → EXEC");
    printf(" Worker asig.:  %-31d \n", query->worker_asignado);
    printf("════════════════════════════════════════════════\n");
    printf("\n");
    
    log_info(logger, "## Se envía la Query %d (prioridad %d) al Worker %d (worker_asignado: %d)",
             query->query_id, query->prioridad, worker_id, query->worker_asignado);
}

void logging_desalojo_query(t_query* query, int worker_id, const char* motivo) {
    printf("\n");
    printf("════════════════════════════════════════════════\n");
    printf("              QUERY DESALOJADA                  \n");
    printf("════════════════════════════════════════════════\n");
    printf(" Query ID:      %-31d \n", query->query_id);
    printf(" Worker ID:     %-31d \n", worker_id);
    printf(" Prioridad:     %-31d \n", query->prioridad);
    printf(" PC guardado:   %-31d \n", query->pc);
    printf(" Motivo:        %-31s \n", motivo);
    printf(" Estado:        %-31s \n", "EXEC → READY");
    printf(" Worker asig.:  %-31d \n", query->worker_asignado);
    printf("════════════════════════════════════════════════\n");
    printf("\n");
    
    log_info(logger, "## Se desaloja la Query %d (prioridad %d) del Worker %d (worker_asignado: %d) - Motivo: %s",
             query->query_id, query->prioridad, worker_id, query->worker_asignado, motivo);
}

void logging_finalizacion_query(int query_id, int worker_id) {
    log_info(logger, "## Se terminó la Query %d en el Worker %d",
             query_id, worker_id);
}

void logging_cambio_prioridad(int query_id, int prioridad_anterior, int prioridad_nueva) {
    log_info(logger, "## %d Cambio de prioridad: %d → %d",
             query_id, prioridad_anterior, prioridad_nueva);
}

void logging_envio_lectura(int query_id, int worker_id) {
    log_info(logger, "## Se envía un mensaje de lectura de la Query %d en el Worker %d al Query Control",
             query_id, worker_id);
}

void mostrar_resultado_read_consola(uint32_t query_id, int worker_id, const char* file_tag, 
                                    uint32_t size_datos, char* datos) {
    printf("\n");
    printf("────────────────────────────────────────────────────────────────────────────────\n");
    printf("                     RESULTADO READ - MASTER\n");
    printf("────────────────────────────────────────────────────────────────────────────────\n");
    printf("Query ID:  %u\n", query_id);
    printf("Worker ID: %d\n", worker_id);
    printf("File:      %s\n", file_tag);
    printf("Tamaño:    %u bytes\n", size_datos);
    printf("────────────────────────────────────────────────────────────────────────────────\n");
    printf("Datos leídos:\n");
    printf("\n");
    
    // Procesar el buffer para concatenar bloques y manejar \0 como separadores
    char* buffer_procesado = malloc(size_datos + 1);
    uint32_t pos_procesado = 0;
    uint32_t pos_original = 0;
    
    while (pos_original < size_datos) {
        uint32_t inicio_linea = pos_original;
        while (inicio_linea < size_datos && datos[inicio_linea] == '\0') {
            inicio_linea++;
        }
        
        if (inicio_linea >= size_datos) break;
        
        uint32_t fin_linea = inicio_linea;
        while (fin_linea < size_datos && datos[fin_linea] != '\0') {
            fin_linea++;
        }
        
        uint32_t longitud_linea = fin_linea - inicio_linea;
        if (longitud_linea > 0) {
            if (pos_procesado > 0) {
                buffer_procesado[pos_procesado++] = '\n';
            }
            
            memcpy(buffer_procesado + pos_procesado, datos + inicio_linea, longitud_linea);
            pos_procesado += longitud_linea;
        }
        
        pos_original = fin_linea + 1;
    }
    
    buffer_procesado[pos_procesado] = '\0';
    
    if (pos_procesado > 0) {
        printf("%s\n", buffer_procesado);
    } else {
        printf("(Sin datos visibles)\n");
    }
    
    free(buffer_procesado);
    printf("────────────────────────────────────────────────────────────────────────────────\n");
    printf("\n");
}

// ==================== UTILIDADES ADICIONALES ====================

void cancelar_query(t_query* query) {
    query->cancelada = true;
    
    if (query->estado == QUERY_READY) {
        finalizar_query(query, "Query Control desconectado");
    } else if (query->estado == QUERY_EXEC) {
        t_worker* worker = buscar_worker_por_id(query->worker_asignado);
        if (worker != NULL) {
            desalojar_worker_seguro(worker, "DESCONEXION");
        }
        finalizar_query(query, "Query Control desconectado");
    }
}

t_query* buscar_query_por_socket(int socket_qc) {
    pthread_mutex_lock(&mutex_queries);
    
    t_query* query_encontrada = NULL;
    for (int i = 0; i < list_size(lista_queries_ready); i++) {
        t_query* query = list_get(lista_queries_ready, i);
        if (query->socket_query_control == socket_qc) {
            query_encontrada = query;
            break;
        }
    }
    
    pthread_mutex_unlock(&mutex_queries);
    return query_encontrada;
}

