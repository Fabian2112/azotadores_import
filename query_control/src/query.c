#include "query.h"
#include <cliente.h>

t_log* logger = NULL;
t_config_query* config_global = NULL;
t_query_info* query_info_global = NULL;

int main(int argc, char* argv[]) {
    saludar("query_control");
    
    // Validar argumentos
    if (argc != 4) {
        fprintf(stderr, "Uso: %s [archivo_config] [archivo_query] [prioridad]\n", argv[0]);
        fprintf(stderr, "Ejemplo: ./bin/query query.config query_ejemplo 5\n");
        return EXIT_FAILURE;
    }
    
    // Cargar configuración
    config_global = cargar_configuracion(argv[1]);
    if (config_global == NULL) {
        fprintf(stderr, "Error al cargar la configuración\n");
        return EXIT_FAILURE;
    }
    
    // Inicializar logger
    logger = log_create("query.log", "Query_Control", true, 
                        log_level_from_string(config_global->log_level));
    
    if (logger == NULL) {
        fprintf(stderr, "Error al crear el logger\n");
        destruir_config_query(config_global);
        return EXIT_FAILURE;
    }
    
    log_info(logger, "=== Iniciando Query Control ===");
    log_info(logger, "Archivo de Query: %s", argv[2]);
    log_info(logger, "Prioridad: %s", argv[3]);
    
    // Crear estructura de información de query
    query_info_global = malloc(sizeof(t_query_info));
    query_info_global->archivo_query = strdup(argv[2]);
    query_info_global->prioridad = atoi(argv[3]);
    query_info_global->socket_master = -1;
    
    // Conectar con Master
    conectar_con_master(query_info_global, config_global);
    
    if (query_info_global->socket_master == -1) {
        log_error(logger, "No se pudo establecer conexión con Master");
        liberar_recursos(query_info_global, config_global);
        return EXIT_FAILURE;
    }
    
    // Enviar solicitud de ejecución
    enviar_solicitud_query(query_info_global);
    
    // Esperar respuestas del Master
    esperar_respuestas_master(query_info_global);
    
    // Liberar recursos
    liberar_recursos(query_info_global, config_global);
    
    log_info(logger, "=== Query Control finalizado ===");
    log_destroy(logger);
    
    return EXIT_SUCCESS;
}

t_config_query* cargar_configuracion(char* path_config) {
    t_config* config = config_create(path_config);
    
    if (config == NULL) {
        fprintf(stderr, "Error: No se pudo abrir el archivo de configuración: %s\n", path_config);
        return NULL;
    }
    
    t_config_query* config_query = malloc(sizeof(t_config_query));
    
    // Validar y cargar IP_MASTER
    if (!config_has_property(config, "IP_MASTER")) {
        fprintf(stderr, "Error: Falta la propiedad IP_MASTER en el archivo de configuración\n");
        free(config_query);
        config_destroy(config);
        return NULL;
    }
    config_query->ip_master = strdup(config_get_string_value(config, "IP_MASTER"));
    
    // Validar y cargar PUERTO_MASTER
    if (!config_has_property(config, "PUERTO_MASTER")) {
        fprintf(stderr, "Error: Falta la propiedad PUERTO_MASTER en el archivo de configuración\n");
        free(config_query->ip_master);
        free(config_query);
        config_destroy(config);
        return NULL;
    }
    config_query->puerto_master = config_get_int_value(config, "PUERTO_MASTER");
    
    // Validar y cargar LOG_LEVEL
    if (!config_has_property(config, "LOG_LEVEL")) {
        fprintf(stderr, "Error: Falta la propiedad LOG_LEVEL en el archivo de configuración\n");
        free(config_query->ip_master);
        free(config_query);
        config_destroy(config);
        return NULL;
    }
    config_query->log_level = strdup(config_get_string_value(config, "LOG_LEVEL"));
    
    config_destroy(config);
    return config_query;
}

void conectar_con_master(t_query_info* query_info, t_config_query* config) {
    log_info(logger, "Intentando conectar con Master en %s:%d", 
             config->ip_master, config->puerto_master);
    
    query_info->socket_master = crear_conexion(logger, config->ip_master, 
                                               config->puerto_master);
    
    if (query_info->socket_master == -1) {
        log_error(logger, "Error al conectar con Master");
        return;
    }
    
    log_info(logger, "## Conexión al Master exitosa. IP: %s, Puerto: %d", 
             config->ip_master, config->puerto_master);
}

void enviar_solicitud_query(t_query_info* query_info) {
    log_info(logger, "## Solicitud de ejecución de Query: %s, prioridad: %d", 
             query_info->archivo_query, query_info->prioridad);
    
    // Crear paquete con código de operación QUERY_CONTROL
    t_paquete* paquete = crear_paquete(QUERY_CONTROL, logger);
    
    if (paquete == NULL) {
        log_error(logger, "Error al crear paquete para enviar query");
        return;
    }
    
    // Agregar nombre del archivo de query
    agregar_a_paquete(paquete, query_info->archivo_query, 
                     strlen(query_info->archivo_query) + 1);
    
    // Agregar prioridad
    agregar_a_paquete(paquete, &(query_info->prioridad), sizeof(int));
    
    // Enviar paquete
    enviar_paquete(paquete, query_info->socket_master);
    
    // Liberar paquete
    free(paquete->buffer->stream);
    free(paquete->buffer);
    free(paquete);
    
    log_info(logger, "Solicitud de Query enviada exitosamente");
}

void esperar_respuestas_master(t_query_info* query_info) {
    log_info(logger, "Esperando respuestas del Master...");
    
    bool continuar = true;
    
    while (continuar) {
        // Recibir código de operación
        op_code cod_op;
        ssize_t bytes_recibidos = recv(query_info->socket_master, &cod_op, 
                                      sizeof(op_code), MSG_WAITALL);
        
        if (bytes_recibidos <= 0) {
            if (bytes_recibidos == 0) {
                log_warning(logger, "Master cerró la conexión");
            } else {
                log_error(logger, "Error al recibir código de operación: %s", 
                         strerror(errno));
            }
            continuar = false;
            break;
        }
        
        log_debug(logger, "Código de operación recibido: %d", cod_op);
        
        switch (cod_op) {
            case READ: {
                // Recibir tamaño del buffer
                int size;
                recv(query_info->socket_master, &size, sizeof(int), MSG_WAITALL);
                
                // Recibir nombre del File (formato File:Tag)
                int tam_file;
                recv(query_info->socket_master, &tam_file, sizeof(int), MSG_WAITALL);
                char* nombre_file = malloc(tam_file);
                recv(query_info->socket_master, nombre_file, tam_file, MSG_WAITALL);
                
                // Recibir contenido leído
                int tam_contenido;
                recv(query_info->socket_master, &tam_contenido, sizeof(int), MSG_WAITALL);
                char* contenido = malloc(tam_contenido);
                recv(query_info->socket_master, contenido, tam_contenido, MSG_WAITALL);
                
                log_info(logger, "## Lectura realizada: File %s, contenido: %s", 
                        nombre_file, contenido);
                
                free(nombre_file);
                free(contenido);
                break;
            }
            
            case EXIT: {
                // Recibir tamaño del buffer
                int size;
                recv(query_info->socket_master, &size, sizeof(int), MSG_WAITALL);
                
                // Recibir motivo de finalización
                int tam_motivo;
                recv(query_info->socket_master, &tam_motivo, sizeof(int), MSG_WAITALL);
                char* motivo = malloc(tam_motivo);
                recv(query_info->socket_master, motivo, tam_motivo, MSG_WAITALL);
                
                log_info(logger, "## Query Finalizada - %s", motivo);
                
                free(motivo);
                continuar = false;
                break;
            }
            
            case SYSCALL_ERROR: {
                // Recibir tamaño del buffer
                int size;
                recv(query_info->socket_master, &size, sizeof(int), MSG_WAITALL);
                
                // Recibir mensaje de error
                int tam_error;
                recv(query_info->socket_master, &tam_error, sizeof(int), MSG_WAITALL);
                char* error = malloc(tam_error);
                recv(query_info->socket_master, error, tam_error, MSG_WAITALL);
                
                log_error(logger, "Error en ejecución de Query: %s", error);
                log_info(logger, "## Query Finalizada - Error: %s", error);
                
                free(error);
                continuar = false;
                break;
            }
            
            default:
                log_warning(logger, "Código de operación no reconocido: %d", cod_op);
                break;
        }
    }
    
    log_info(logger, "Finalizada la espera de respuestas del Master");
}

void liberar_recursos(t_query_info* query_info, t_config_query* config) {
    if (query_info != NULL) {
        if (query_info->socket_master != -1) {
            liberar_conexion(query_info->socket_master);
            log_info(logger, "Conexión con Master cerrada");
        }
        if (query_info->archivo_query != NULL) {
            free(query_info->archivo_query);
        }
        free(query_info);
    }
    
    destruir_config_query(config);
}

void destruir_config_query(t_config_query* config) {
    if (config != NULL) {
        if (config->ip_master != NULL) {
            free(config->ip_master);
        }
        if (config->log_level != NULL) {
            free(config->log_level);
        }
        free(config);
    }
}