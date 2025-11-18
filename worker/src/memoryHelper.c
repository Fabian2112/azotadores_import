#include "memoryHelper.h"

extern t_log* logger;
static t_memoria_interna* memoria = NULL;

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

// FUNCIONES DE ACCESO A MEMORIA
void* memory_leer(const char* file_tag, uint32_t nro_pagina) {
    usleep(memoria->retardo * 1000);

    t_pagina* pagina = memory_buscar_pagina(file_tag, nro_pagina);
    if (!pagina || !pagina->presente) {
        log_info(logger, "PAGE FAULT en lectura (%s, pag=%u)", file_tag, nro_pagina);
        // Aquí se invocará luego a memory_cargar_pagina()
        return NULL;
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
        // cargamos la página desde storage si hace falta
        return;
    }

    void* ptr = memory_get_marco_ptr(pagina->marco);
    memcpy(ptr, contenido, memoria->tam_pagina);

    pagina->modificada = true;
    pagina->usada = true;
    pagina->last_used = memory_timestamp();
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

void memory_cargar_pagina(const char* file_tag, uint32_t nro_pagina, t_buffer* buffer) {
    if (!memoria || list_is_empty(memoria->marcos_libres)) {
        log_error(logger, "No hay marcos libres para cargar página %s:%u", file_tag, nro_pagina);
        return;
    }
    
    // Obtener un marco libre
    uint32_t marco = (uint32_t)(intptr_t)list_remove(memoria->marcos_libres, 0);
    
    // Crear nueva página
    t_pagina* pagina = malloc(sizeof(t_pagina));
    pagina->file_tag = strdup(file_tag);
    pagina->nro_pagina = nro_pagina;
    pagina->presente = true;
    pagina->modificada = false;
    pagina->usada = true;
    pagina->marco = marco;
    pagina->last_used = memory_timestamp();
    
    // Agregar a la tabla correspondiente
    t_tabla_paginas_interna* tabla = memory_get_tabla(file_tag);
    list_add(tabla->paginas, pagina);
    
    // Copiar datos del buffer al marco
    void* ptr_marco = memory_get_marco_ptr(marco);
    if (buffer && buffer->stream && buffer->size > 0) {
        size_t copy_size = (buffer->size < memoria->tam_pagina) ? buffer->size : memoria->tam_pagina;
        memcpy(ptr_marco, buffer->stream, copy_size);
    } else {
        // Limpiar el marco si no hay datos
        memset(ptr_marco, 0, memoria->tam_pagina);
    }
    
    log_info(logger, "Página %s:%u cargada en marco %u", file_tag, nro_pagina, marco);
}