#include "memoryHelper.h"
#include "queryHelper.h"
#include <string.h>
#include <stdlib.h>
#include <unistd.h>

extern t_log* logger;
t_memoria_interna* memoria = NULL;

// FUNCIONES DE INICIALIZACIÓN Y DESTRUCCIÓN
void memory_init(uint32_t tam_memoria, uint32_t tam_pagina, uint32_t retardo, const char* algoritmo) {
    memoria = malloc(sizeof(t_memoria_interna));

    memoria->base_memoria = malloc(tam_memoria);
    memoria->tamanio = tam_memoria;
    memoria->tam_pagina = tam_pagina;
    memoria->cant_marcos = tam_memoria / tam_pagina;
    memoria->retardo = retardo;
    memoria->algoritmo = strdup(algoritmo);
    memoria->tablas = list_create();
    memoria->marcos_libres = list_create();
    memoria->puntero_clock = 0;

    for (uint32_t i = 0; i < memoria->cant_marcos; i++)
        list_add(memoria->marcos_libres, (void*)(intptr_t)i);

    if (logger) {
        log_info(logger, "Memoria inicializada: %u bytes, %u marcos de %u, algoritmo=%s", tam_memoria, memoria->cant_marcos, tam_pagina, algoritmo);
    }
}

void memory_destroy(void) {
    if (!memoria) return;

    // Liberar tablas y páginas
    for (int i = 0; i < list_size(memoria->tablas); i++) {
        t_tabla_paginas_interna* tabla = list_get(memoria->tablas, i);
        for (int j = 0; j < list_size(tabla->paginas); j++) {
            t_pagina* p = list_get(tabla->paginas, j);
            free(p->file_tag);
            free(p);
        }
        list_destroy(tabla->paginas);
        free(tabla->file_tag);
        free(tabla);
    }

    list_destroy(memoria->tablas);
    list_destroy(memoria->marcos_libres);

    free(memoria->algoritmo);
    free(memoria->base_memoria);
    free(memoria);
    memoria = NULL;

    log_info(logger, "Memoria interna destruida correctamente.");
}

// FUNCIONES DE TABLAS Y PÁGINAS
t_tabla_paginas_interna* memory_get_tabla(const char* file_tag) {
    // Busco existente
    for (int i = 0; i < list_size(memoria->tablas); i++) {
        t_tabla_paginas_interna* t = list_get(memoria->tablas, i);
        if (strcmp(t->file_tag, file_tag) == 0) 
            return t;
    }

    // Si no existe, creo una nueva
    t_tabla_paginas_interna* nueva = malloc(sizeof(t_tabla_paginas_interna));
    nueva->file_tag = strdup(file_tag);
    nueva->paginas = list_create();
    list_add(memoria->tablas, nueva);
    return nueva;
}

t_pagina* memory_buscar_pagina(const char* file_tag, uint32_t nro_pagina) {
    t_tabla_paginas_interna* tabla = memory_get_tabla(file_tag);
    for (int i = 0; i < list_size(tabla->paginas); i++) {
        t_pagina* p = list_get(tabla->paginas, i);
        if (p->nro_pagina == nro_pagina) 
            return p;
    }

    return NULL;
}

void* memory_leer_interruptible(const char* file_tag, uint32_t nro_pagina) {
    // ✅ VERIFICAR DESALOJO ANTES DE COMENZAR
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        return NULL;
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    usleep(memoria->retardo * 1000);
    
    // ✅ VERIFICAR DESALOJO DESPUÉS DE RETARDO
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        return NULL;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    t_pagina* pagina = memory_buscar_pagina(file_tag, nro_pagina);

    // PAGE FAULT → cargar página de forma interruptible
    if (!pagina || !pagina->presente) {
        log_info(logger, "PAGE FAULT en lectura (%s, pag=%u)", file_tag, nro_pagina);
        
        // ✅ VERIFICAR DESALOJO ANTES DE SOLICITAR AL STORAGE
        pthread_mutex_lock(&worker_state->mutex);
        if (worker_state->debe_desalojar) {
            pthread_mutex_unlock(&worker_state->mutex);
            return NULL;
        }
        pthread_mutex_unlock(&worker_state->mutex);
        
        t_buffer* buffer = storage_solicitar_pagina_interruptible(file_tag, nro_pagina);
        
        // ✅ VERIFICAR DESALOJO DESPUÉS DE SOLICITAR (puede haber tardado)
        pthread_mutex_lock(&worker_state->mutex);
        if (worker_state->debe_desalojar) {
            pthread_mutex_unlock(&worker_state->mutex);
            if (buffer) {
                free(buffer->stream);
                free(buffer);
            }
            return NULL;
        }
        pthread_mutex_unlock(&worker_state->mutex);
        
        // Cargar página en memoria (sin desalojo aquí, ya verificamos)
        if (buffer) {
            memory_cargar_pagina(file_tag, nro_pagina, buffer);
            free(buffer->stream);
            free(buffer);
        }
        
        pagina = memory_buscar_pagina(file_tag, nro_pagina);

        if (!pagina || !pagina->presente) {
            log_error(logger, "Error al cargar página %s:%u después de PAGE FAULT", file_tag, nro_pagina);
            return NULL;
        }
    }

    // Actualizar timestamp y marca de uso (sin verificación aquí para mantener consistencia)
    pagina->last_used = memory_timestamp();
    pagina->usada = true;

    return memory_get_marco_ptr(pagina->marco);
}

// FUNCIONES DE ACCESO A MEMORIA
void* memory_leer(const char* file_tag, uint32_t nro_pagina) {
    usleep(memoria->retardo * 1000);

    t_pagina* pagina = memory_buscar_pagina(file_tag, nro_pagina);

    // PAGE FAULT → cargar página
    if (!pagina || !pagina->presente) {
        log_info(logger, "PAGE FAULT en lectura (%s, pag=%u)", file_tag, nro_pagina);
        t_buffer* buffer = storage_solicitar_pagina(file_tag, nro_pagina);
        memory_cargar_pagina(file_tag, nro_pagina, buffer);
        if (buffer) {
            free(buffer->stream);
            free(buffer);
        }
        pagina = memory_buscar_pagina(file_tag, nro_pagina);

        if (!pagina || !pagina->presente) {
            log_error(logger, "Error al cargar página %s:%u después de PAGE FAULT", file_tag, nro_pagina);
            return NULL;
        }
    }

    pagina->last_used = memory_timestamp();
    pagina->usada = true;

    return memory_get_marco_ptr(pagina->marco);
}

void memory_escribir(const char* file_tag, uint32_t nro_pagina, void* contenido) {
    usleep(memoria->retardo * 1000);

    t_pagina* pagina = memory_buscar_pagina(file_tag, nro_pagina);
    if (!pagina || !pagina->presente) {
        log_info(logger, "PAGE FAULT en escritura (%s, pag=%u)", file_tag, nro_pagina);
        
        t_buffer* buffer = storage_solicitar_pagina(file_tag, nro_pagina);
        memory_cargar_pagina(file_tag, nro_pagina, buffer);

        if (buffer) {
            free(buffer->stream);
            free(buffer);
        }
        pagina = memory_buscar_pagina(file_tag, nro_pagina);

        if (!pagina || !pagina->presente) {
            log_error(logger, "Error al cargar página %s:%u después de PAGE FAULT", file_tag, nro_pagina);
            return;
        }
    }

    void* ptr = memory_get_marco_ptr(pagina->marco);
    memcpy(ptr, contenido, memoria->tam_pagina);

    pagina->modificada = true;
    pagina->usada = true;
    pagina->last_used = memory_timestamp();
    
    log_debug(logger, "Escritura OK en %s:%u (marco=%u)", file_tag, nro_pagina, pagina->marco);
}

// FUNCIONES AUXILIARES
void* memory_get_marco_ptr(uint32_t marco) {
    return ((char*)memoria->base_memoria) + (marco * memoria->tam_pagina);
}

uint64_t memory_timestamp(void) {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (uint64_t)tv.tv_sec * 1000u + (uint64_t)tv.tv_usec / 1000u;
}


// FUNCIONES PARA REEMPLAZO DE PÁGINAS

// Escribir página modificada al Storage antes de desalojarla
static void escribir_pagina_modificada_a_storage(t_pagina* pagina) {
    if (!pagina->modificada) {
        return; // No hace falta escribir
    }

    log_info(logger, "Escribiendo página modificada %s:%u al Storage antes de reemplazo", 
             pagina->file_tag, pagina->nro_pagina);

    // Parsear file_tag en filename y tag
    char* filename;
    char* tag;
    char* copia = strdup(pagina->file_tag);
    char* separador = strchr(copia, ':');
    
    if (separador) {
        *separador = '\0';
        filename = strdup(copia);
        tag = strdup(separador + 1);
    } else {
        filename = strdup(copia);
        tag = strdup("BASE");
    }
    free(copia);

    // Enviar OP_WRITE al Storage
    int cod_op_write = htonl(OP_WRITE);
    send(socket_storage, &cod_op_write, sizeof(int), MSG_NOSIGNAL);

    // Enviar filename
    uint32_t tam_filename = htonl((uint32_t)(strlen(filename) + 1));
    send(socket_storage, &tam_filename, sizeof(uint32_t), MSG_NOSIGNAL);
    send(socket_storage, filename, strlen(filename) + 1, MSG_NOSIGNAL);

    // Enviar tag
    uint32_t tam_tag = htonl((uint32_t)(strlen(tag) + 1));
    send(socket_storage, &tam_tag, sizeof(uint32_t), MSG_NOSIGNAL);
    send(socket_storage, tag, strlen(tag) + 1, MSG_NOSIGNAL);

    // Enviar offset en bytes (nro_pagina * tam_pagina)
    uint32_t offset = pagina->nro_pagina * memoria->tam_pagina;
    uint32_t offset_network = htonl(offset);
    send(socket_storage, &offset_network, sizeof(uint32_t), MSG_NOSIGNAL);

    // Enviar datos del marco
    void* ptr_marco = memory_get_marco_ptr(pagina->marco);
    uint32_t data_size = memoria->tam_pagina;
    uint32_t data_size_network = htonl(data_size);
    send(socket_storage, &data_size_network, sizeof(uint32_t), MSG_NOSIGNAL);
    send(socket_storage, ptr_marco, data_size, MSG_NOSIGNAL);

    // Esperar respuesta
    int respuesta_network;
    recv(socket_storage, &respuesta_network, sizeof(int), MSG_WAITALL);
    int respuesta = ntohl(respuesta_network);

    if (respuesta == OP_OK) {
        log_info(logger, "Página %s:%u escrita exitosamente al Storage", 
                 pagina->file_tag, pagina->nro_pagina);
        pagina->modificada = false;
    } else {
        log_error(logger, "Error al escribir página %s:%u al Storage", 
                  pagina->file_tag, pagina->nro_pagina);
    }

    free(filename);
    free(tag);
}

// Seleccionar víctima usando LRU
static t_pagina* seleccionar_victima_lru(void) {
    t_pagina* victima = NULL;
    uint64_t min_timestamp = UINT64_MAX;

    // Recorrer TODAS las páginas de TODAS las tablas
    for (int i = 0; i < list_size(memoria->tablas); i++) {
        t_tabla_paginas_interna* tabla = list_get(memoria->tablas, i);
        
        for (int j = 0; j < list_size(tabla->paginas); j++) {
            t_pagina* p = list_get(tabla->paginas, j);
            
            if (p->presente && p->last_used < min_timestamp) {
                min_timestamp = p->last_used;
                victima = p;
            }
        }
    }

    return victima;
}

// Seleccionar víctima usando CLOCK-M
static t_pagina* seleccionar_victima_clock(void) {
    // Crear lista plana de todas las páginas presentes
    t_list* todas_paginas = list_create();
    
    for (int i = 0; i < list_size(memoria->tablas); i++) {
        t_tabla_paginas_interna* tabla = list_get(memoria->tablas, i);
        for (int j = 0; j < list_size(tabla->paginas); j++) {
            t_pagina* p = list_get(tabla->paginas, j);
            if (p->presente) {
                list_add(todas_paginas, p);
            }
        }
    }

    if (list_is_empty(todas_paginas)) {
        list_destroy(todas_paginas);
        return NULL;
    }

    int total_paginas = list_size(todas_paginas);
    t_pagina* victima = NULL;

    // CLOCK-M en dos vueltas
    // Vuelta 1: buscar U=0, M=0 (limpiando U=1)
    int recorridas = 0;
    while (recorridas < total_paginas && !victima) {
        if (memoria->puntero_clock >= total_paginas) memoria->puntero_clock = 0;
        t_pagina* p = list_get(todas_paginas, memoria->puntero_clock);

        if (!p->usada && !p->modificada) {
            victima = p;
            break;
        }

        if (p->usada) p->usada = false;

        memoria->puntero_clock = (memoria->puntero_clock + 1) % total_paginas;
        recorridas++;
    }

    // Vuelta 2: buscar U=0, M=1
    if (!victima) {
        recorridas = 0;
        while (recorridas < total_paginas && !victima) {
            if (memoria->puntero_clock >= total_paginas) memoria->puntero_clock = 0;
            t_pagina* p = list_get(todas_paginas, memoria->puntero_clock);

            if (!p->usada && p->modificada) {
                victima = p;
                break;
            }

            memoria->puntero_clock = (memoria->puntero_clock + 1) % total_paginas;
            recorridas++;
        }
    }

    // Si aún no hay víctima, tomar la actual
    if (!victima && !list_is_empty(todas_paginas)) {
        victima = list_get(todas_paginas, memoria->puntero_clock);
    }

    // Avanzar puntero para la próxima vez
    memoria->puntero_clock = (memoria->puntero_clock + 1) % total_paginas;

    list_destroy(todas_paginas);
    return victima;
}

// Liberar marco y devolver a la lista de libres
static void liberar_marco(uint32_t marco) {
    list_add(memoria->marcos_libres, (void*)(intptr_t)marco);
}

// Obtener marco libre o aplicar reemplazo
static uint32_t obtener_marco_libre_o_reemplazar(const char* nuevo_file_tag, uint32_t nueva_pagina) {
    // Primero intentar obtener marco libre
    if (!list_is_empty(memoria->marcos_libres)) {
        uint32_t marco = (uint32_t)(intptr_t)list_remove(memoria->marcos_libres, 0);
        log_debug(logger, "Marco %u asignado (estaba libre)", marco);
        return marco;
    }

    // No hay marcos libres, aplicar algoritmo de reemplazo
    log_info(logger, "MEMORIA LLENA - Aplicando algoritmo de reemplazo: %s", 
             memoria->algoritmo);

    t_pagina* victima = NULL;

    if (strcmp(memoria->algoritmo, "LRU") == 0) {
        victima = seleccionar_victima_lru();
    } else if (strcmp(memoria->algoritmo, "CLOCK") == 0 || 
               strcmp(memoria->algoritmo, "CLOCK-M") == 0) {
        victima = seleccionar_victima_clock();
    } else {
        log_error(logger, "Algoritmo de reemplazo desconocido: %s", memoria->algoritmo);
        return (uint32_t)-1;
    }

    if (!victima) {
        log_error(logger, "No se pudo seleccionar página víctima");
        return (uint32_t)-1;
    }

    log_info(logger, "Página víctima: %s:%u (marco %u, modificada=%s)", 
             victima->file_tag, victima->nro_pagina, victima->marco,
             victima->modificada ? "SÍ" : "NO");

    // LOG obligatorio de reemplazo
    if (logger) {
        log_info(logger,
                 "## Query %u: Se reemplaza la página %s/%u por la %s/%u",
                 current_query_id,
                 victima->file_tag, victima->nro_pagina,
                 nuevo_file_tag, nueva_pagina);
    }

    // Si está modificada, escribir al Storage
    if (victima->modificada) {
        escribir_pagina_modificada_a_storage(victima);
    }

    uint32_t marco_liberado = victima->marco;

    // Marcar página como no presente
    victima->presente = false;
    victima->marco = (uint32_t)-1;
    victima->usada = false;

    // LOG OBLIGATORIO Liberación de Marco
    if (logger) {
        const char* sep = strchr(victima->file_tag, ':');
        char* file_only = NULL;
        char* tag_only = NULL;
        if (sep) {
            size_t len = (size_t)(sep - victima->file_tag);
            file_only = malloc(len + 1);
            memcpy(file_only, victima->file_tag, len);
            file_only[len] = '\0';
            tag_only = strdup(sep + 1);
        } else {
            file_only = strdup(victima->file_tag);
            tag_only = strdup("BASE");
        }
        log_info(logger,
                 "## Query %u: Se libera el Marco: %u perteneciente al - File: %s - Tag: %s",
                 current_query_id, marco_liberado, file_only, tag_only);
        free(file_only);
        free(tag_only);
    }

    log_info(logger, "Marco %u liberado (reemplazo de %s:%u)", 
             marco_liberado, victima->file_tag, victima->nro_pagina);

    return marco_liberado;
}


void memory_cargar_pagina(const char* file_tag, uint32_t nro_pagina, t_buffer* buffer) {

    log_info(logger, "ingresando a memory_cargar_pagina");

    if (!memoria) {
        log_error(logger, "Memoria no inicializada");
        return;
    }

    // Buscar si ya existe la página
    t_pagina* pagina = memory_buscar_pagina(file_tag, nro_pagina);

    if (pagina && pagina->presente) {
        // Ya está cargada, solo actualizar timestamp
        log_debug(logger, "Página %s:%u ya presente en marco %u", 
                 file_tag, nro_pagina, pagina->marco);
        pagina->last_used = memory_timestamp();
        pagina->usada = true;
        return;
    }

    // Obtener marco (libre o mediante reemplazo)
    uint32_t marco = obtener_marco_libre_o_reemplazar(file_tag, nro_pagina);

    if (marco == (uint32_t)-1) {
        log_error(logger, "CRÍTICO: No se pudo obtener marco para %s:%u", 
                 file_tag, nro_pagina);
        return;
    }

    // Si la página no existe, crearla
    if (!pagina) {
        pagina = malloc(sizeof(t_pagina));
        pagina->file_tag = strdup(file_tag);
        pagina->nro_pagina = nro_pagina;
        pagina->presente = false;
        pagina->modificada = false;
        pagina->usada = false;
        pagina->marco = (uint32_t)-1;
        pagina->last_used = 0;

        t_tabla_paginas_interna* tabla = memory_get_tabla(file_tag);
        list_add(tabla->paginas, pagina);

    }

    // Copiar datos al marco
    void* ptr_marco = memory_get_marco_ptr(marco);
    
    if (buffer && buffer->stream && buffer->size > 0) {
        size_t copy_size = (buffer->size < memoria->tam_pagina) ? 
                          buffer->size : memoria->tam_pagina;
        memcpy(ptr_marco, buffer->stream, copy_size);

        // Llenar resto con ceros si es necesario
        if (copy_size < memoria->tam_pagina) {
            memset((char*)ptr_marco + copy_size, 0, memoria->tam_pagina - copy_size);
        }
    } else {
        memset(ptr_marco, 0, memoria->tam_pagina);
    }

    // Actualizar metadata de la página
    pagina->presente = true;
    pagina->marco = marco;
    pagina->modificada = false;
    pagina->usada = true;
    pagina->last_used = memory_timestamp();

    // LOG OBLIGATORIO Asignar Marco
    if (logger) {
        // Separar file y tag para el log
        const char* sep = strchr(file_tag, ':');
        char* file_only = NULL;
        char* tag_only = NULL;
        if (sep) {
            size_t len = (size_t)(sep - file_tag);
            file_only = malloc(len + 1);
            memcpy(file_only, file_tag, len);
            file_only[len] = '\0';
            tag_only = strdup(sep + 1);
        } else {
            file_only = strdup(file_tag);
            tag_only = strdup("BASE");
        }

        log_info(logger,
                 "## Query %u: Se asigna el Marco: %u a la Página: %u perteneciente al - File: %s - Tag: %s",
                 current_query_id, marco, pagina->nro_pagina, file_only, tag_only);
        free(file_only);
        free(tag_only);
    }

    log_info(logger, "Página %s:%u cargada en marco %u", file_tag, nro_pagina, marco);
}


// NUEVA FUNCIÓN (para DELETE)
void memory_liberar_archivo(const char* file_tag) {
    if (!memoria) return;

    log_info(logger, "Liberando páginas de: %s", file_tag);

    // Buscar la tabla correspondiente
    t_tabla_paginas_interna* tabla = NULL;
    int tabla_index = -1;

    for (int i = 0; i < list_size(memoria->tablas); i++) {
        t_tabla_paginas_interna* t = list_get(memoria->tablas, i);
        if (strcmp(t->file_tag, file_tag) == 0) {
            tabla = t;
            tabla_index = i;
            break;
        }
    }

    if (!tabla) {
        log_debug(logger, "No hay páginas de %s en memoria", file_tag);
        return;
    }

    int liberadas = 0;

    // Liberar todas las páginas de esta tabla
    for (int i = list_size(tabla->paginas) - 1; i >= 0; i--) {
        t_pagina* pagina = list_get(tabla->paginas, i);

        if (pagina->presente) {
            // NO escribir al Storage porque el archivo fue eliminado
            // Devolver marco a la lista de libres
            liberar_marco(pagina->marco);
            log_debug(logger, "Marco %u liberado (%s:%u)", 
                     pagina->marco, file_tag, pagina->nro_pagina);
        }

        // Liberar página
        free(pagina->file_tag);
        list_remove(tabla->paginas, i);
        free(pagina);
        liberadas++;
    }

    // Eliminar tabla si está vacía
    list_destroy(tabla->paginas);
    free(tabla->file_tag);
    list_remove(memoria->tablas, tabla_index);
    free(tabla);

    log_info(logger, "Liberadas %d páginas de %s", liberadas, file_tag);
}

t_buffer* storage_solicitar_pagina_interruptible(const char* file_tag, uint32_t nro_pagina)
{
    // ✅ VERIFICAR DESALOJO AL INICIO
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar || worker_state->cancelar_envios) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "storage_solicitar_pagina_interruptible: cancelado por desalojo");
        return NULL;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    if (socket_storage < 0) {
        log_error(logger, "storage_solicitar_pagina_interruptible: Storage no conectado");
        return NULL;
    }

    log_info(logger, "Solicitando página %s:%u al Storage", file_tag, nro_pagina);

    // 1) Enviar OP_READ
    int cod_op = htonl(OP_READ);
    if (send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL) <= 0) {
        // Verificar si fue por desalojo
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío OP_READ interrumpido por desalojo");
        } else {
            log_error(logger, "Error enviando OP_READ al Storage");
        }
        return NULL;
    }

    // 2) Enviar file_tag - MANTENER MISMA LÓGICA QUE VERSIÓN ORIGINAL
    uint32_t len_tag = strlen(file_tag) + 1;
    uint32_t len_tag_net = htonl(len_tag);

    // ⚠️ CORRECCIÓN: Usar el mismo patrón que la versión original
    if (send(socket_storage, &len_tag_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío tamaño file_tag interrumpido por desalojo");
        } else {
            log_error(logger, "Error enviando tamaño file_tag al Storage");
        }
        return NULL;
    }
    
    if (send(socket_storage, file_tag, len_tag, MSG_NOSIGNAL) <= 0) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío file_tag interrumpido por desalojo");
        } else {
            log_error(logger, "Error enviando file_tag al Storage");
        }
        return NULL;
    }

    // 3) Enviar número de página
    uint32_t pagina_net = htonl(nro_pagina);
    if (send(socket_storage, &pagina_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío número de página interrumpido por desalojo");
        } else {
            log_error(logger, "Error enviando número de página al Storage");
        }
        return NULL;
    }

    // 4) Recibir la página
    // ⚠️ CORRECCIÓN IMPORTANTE: Usar la misma función que la versión original
    // pero envolverla en verificación de desalojo
    t_buffer* buffer = NULL;
    
    // ✅ VERIFICAR DESALOJO ANTES DE RECIBIR
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "⚠️ Recepción página cancelada por desalojo");
        return NULL;
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    // Usar la función existente recibir_pagina_storage() 
    // ya que internamente debe manejar la verificación de desalojo
    buffer = recibir_pagina_storage(logger, socket_storage);
    
    if (!buffer) {
        // Verificar si fue por desalojo
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Recepción página interrumpida por desalojo");
        } else {
            log_error(logger, "Storage devolvió NULL para %s:%u", file_tag, nro_pagina);
        }
        return NULL;
    }

    log_info(logger, "Página recibida desde Storage: %s:%u (%u bytes)",
             file_tag, nro_pagina, buffer->size);

    return buffer;
}

// Versión original se mantiene exactamente igual
t_buffer* storage_solicitar_pagina(const char* file_tag, uint32_t nro_pagina)
{
    if (socket_storage < 0) {
        log_error(logger, "storage_solicitar_pagina: Storage no conectado");
        return NULL;
    }

    log_info(logger, "Solicitando página %s:%u al Storage", file_tag, nro_pagina);

    // 1) Enviar OP_READ
    int cod_op = htonl(OP_READ);
    if (send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "Error enviando OP_READ al Storage");
        return NULL;
    }

    // 2) Enviar file_tag
    uint32_t len_tag = strlen(file_tag) + 1;
    uint32_t len_tag_net = htonl(len_tag);

    if (send(socket_storage, &len_tag_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0 ||
        send(socket_storage, file_tag, len_tag, MSG_NOSIGNAL) <= 0) {
        log_error(logger, "Error enviando file_tag al Storage");
        return NULL;
    }

    // 3) Enviar número de página
    uint32_t pagina_net = htonl(nro_pagina);
    if (send(socket_storage, &pagina_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "Error enviando número de página al Storage");
        return NULL;
    }

    // 4) Recibir la página usando la función ya existente
    t_buffer* buffer = recibir_pagina_storage(logger, socket_storage);
    if (!buffer) {
        log_error(logger, "Storage devolvió NULL para %s:%u", file_tag, nro_pagina);
        return NULL;
    }

    log_info(logger, "Página recibida desde Storage: %s:%u (%u bytes)",
             file_tag, nro_pagina, buffer->size);

    return buffer;
}


bool storage_escribir_pagina_interruptible(const char* file_tag, uint32_t nro_pagina, void* data, uint32_t data_size)
{
    // ✅ VERIFICAR DESALOJO AL INICIO
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar || worker_state->cancelar_envios) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "storage_escribir_pagina_interruptible: cancelado por desalojo");
        return false;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    if (socket_storage < 0) {
        log_error(logger, "storage_escribir_pagina_interruptible: sin conexión a Storage");
        return false;
    }

    // Parsear file_tag => filename, tag
    char* filename = NULL;
    char* tag = NULL;
    bool operacion_interrumpida = false;

    char* copia = strdup(file_tag);
    char* sep = strchr(copia, ':');

    if (sep) {
        *sep = '\0';
        filename = strdup(copia);
        tag = strdup(sep + 1);
    } else {
        filename = strdup(copia);
        tag = strdup("BASE");
    }
    free(copia);

    log_info(logger, "Enviando OP_WRITE para %s:%s (pag=%u)", filename, tag, nro_pagina);

    // 1) Enviar OP_WRITE con verificación
    int op = htonl(OP_WRITE);
    if (send(socket_storage, &op, sizeof(int), MSG_NOSIGNAL) <= 0) {
        // Verificar si fue por desalojo
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío OP_WRITE interrumpido por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        log_error(logger, "Error enviando OP_WRITE");
        goto cleanup;
    }

    // 2) Enviar filename usando función interruptible
    if (!enviar_string_storage_interruptible(filename, socket_storage)) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío filename interrumpido por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        log_error(logger, "Error enviando filename");
        goto cleanup;
    }

    // 3) Enviar tag usando función interruptible
    if (!enviar_string_storage_interruptible(tag, socket_storage)) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío tag interrumpido por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        log_error(logger, "Error enviando tag");
        goto cleanup;
    }

    // 4) Enviar offset en bytes con verificación
    uint32_t offset = nro_pagina * memoria->tam_pagina;
    uint32_t offset_net = htonl(offset);
    if (send(socket_storage, &offset_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío offset interrumpido por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        log_error(logger, "Error enviando offset");
        goto cleanup;
    }

    // 5) Enviar tamaño del bloque/página con verificación
    uint32_t size_net = htonl(data_size);
    if (send(socket_storage, &size_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío tamaño interrumpido por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        log_error(logger, "Error enviando tamaño de página");
        goto cleanup;
    }

    // 6) Enviar los datos con verificación (en chunks para permitir interrupción)
    uint32_t bytes_enviados = 0;
    const uint32_t CHUNK_SIZE = 4096; // Enviar en chunks de 4KB
    
    while (bytes_enviados < data_size) {
        // ✅ VERIFICAR DESALOJO ANTES DE CADA CHUNK
        pthread_mutex_lock(&worker_state->mutex);
        if (worker_state->debe_desalojar) {
            pthread_mutex_unlock(&worker_state->mutex);
            log_warning(logger, "⚠️ Envío datos interrumpido por desalojo (enviados %u/%u bytes)", 
                       bytes_enviados, data_size);
            operacion_interrumpida = true;
            goto cleanup;
        }
        pthread_mutex_unlock(&worker_state->mutex);
        
        uint32_t chunk = (data_size - bytes_enviados < CHUNK_SIZE) ? 
                         data_size - bytes_enviados : CHUNK_SIZE;
        
        ssize_t sent = send(socket_storage, (char*)data + bytes_enviados, chunk, MSG_NOSIGNAL);
        
        if (sent <= 0) {
            pthread_mutex_lock(&worker_state->mutex);
            bool desalojo = worker_state->debe_desalojar;
            pthread_mutex_unlock(&worker_state->mutex);
            
            if (desalojo) {
                log_warning(logger, "⚠️ Envío chunk interrumpido por desalojo");
                operacion_interrumpida = true;
                goto cleanup;
            }
            log_error(logger, "Error enviando datos de página (enviados %u/%u)", 
                     bytes_enviados, data_size);
            goto cleanup;
        }
        
        bytes_enviados += sent;
    }

    // 7) Confirmación usando función interruptible
    if (!recibir_respuesta_storage_simple_interruptible(logger, socket_storage)) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Recepción confirmación interrumpida por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        log_error(logger, "Storage devolvió error al escribir %s:%u", file_tag, nro_pagina);
        goto cleanup;
    }

    // ✅ VERIFICAR DESALOJO FINAL ANTES DE ÉXITO
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "⚠️ Operación completada pero desalojo detectado");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    log_info(logger, "Página %s:%u escrita exitosamente en Storage", file_tag, nro_pagina);

cleanup:
    // Liberar memoria
    if (filename) free(filename);
    if (tag) free(tag);
    
    // Si la operación fue interrumpida por desalojo, retornar false
    if (operacion_interrumpida) {
        return false;
    }
    
    // Verificar si hubo error normal (no desalojo)
    // La función original retorna false si hay cualquier error
    // pero para interruptible podríamos considerar éxito parcial
    return (bytes_enviados == data_size); // Éxito solo si se enviaron todos los bytes
}

// Versión original se mantiene igual
bool storage_escribir_pagina(const char* file_tag, uint32_t nro_pagina, void* data, uint32_t data_size)
{
    if (socket_storage < 0) {
        log_error(logger, "storage_escribir_pagina: sin conexión a Storage");
        return false;
    }

    // Parsear file_tag => filename, tag
    char* filename;
    char* tag;

    char* copia = strdup(file_tag);
    char* sep = strchr(copia, ':');

    if (sep) {
        *sep = '\0';
        filename = strdup(copia);
        tag = strdup(sep + 1);
    } else {
        filename = strdup(copia);
        tag = strdup("BASE");
    }
    free(copia);

    log_info(logger, "Enviando OP_WRITE para %s:%s (pag=%u)", filename, tag, nro_pagina);

    // 1) Enviar OP_WRITE
    int op = htonl(OP_WRITE);
    if (send(socket_storage, &op, sizeof(int), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "Error enviando OP_WRITE");
        goto error;
    }

    // 2) Enviar filename
    uint32_t len_fn = strlen(filename) + 1;
    uint32_t len_fn_net = htonl(len_fn);

    if (send(socket_storage, &len_fn_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0 ||
        send(socket_storage, filename, len_fn, MSG_NOSIGNAL) <= 0) {
        log_error(logger, "Error enviando filename");
        goto error;
    }

    // 3) Enviar tag
    uint32_t len_tag = strlen(tag) + 1;
    uint32_t len_tag_net = htonl(len_tag);

    if (send(socket_storage, &len_tag_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0 ||
        send(socket_storage, tag, len_tag, MSG_NOSIGNAL) <= 0) {
        log_error(logger, "Error enviando tag");
        goto error;
    }

    // 4) Enviar offset en bytes (nro_pagina * tam_pagina)
    uint32_t offset = nro_pagina * memoria->tam_pagina;
    uint32_t offset_net = htonl(offset);
    if (send(socket_storage, &offset_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "Error enviando offset");
        goto error;
    }

    // 5) Enviar tamaño del bloque/página
    uint32_t size_net = htonl(data_size);
    if (send(socket_storage, &size_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "Error enviando tamaño de página");
        goto error;
    }

    // 6) Enviar los datos
    if (send(socket_storage, data, data_size, MSG_NOSIGNAL) != (ssize_t)data_size) {
        log_error(logger, "Error enviando datos de página");
        goto error;
    }

    // 7) Confirmación usando función existente
    if (!recibir_respuesta_storage_simple_interruptible(logger, socket_storage)) {
        log_error(logger, "Storage devolvió error al escribir %s:%u", file_tag, nro_pagina);
        goto error;
    }

    log_info(logger, "Página %s:%u escrita exitosamente en Storage", file_tag, nro_pagina);

    free(filename);
    free(tag);
    return true;

error:
    free(filename);
    free(tag);
    return false;
}
