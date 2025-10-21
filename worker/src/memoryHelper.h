#ifndef MEMORY_HELPER_H_
#define MEMORY_HELPER_H_

#include <stdbool.h>
#include <commons/log.h>
#include <commons/collections/list.h>
#include <commons/string.h>
#include <sys/time.h>
#include <stdint.h>

// ESTRUCTURAS
typedef struct {
    char* file_tag;
    uint32_t nro_pagina;
    uint32_t marco;
    bool presente;
    bool modificada;
    bool usada;
    uint64_t last_used;
} t_pagina;

typedef struct {
    char* file_tag;
    t_list* paginas;
} t_tabla_paginas;

typedef struct {
    void* base_memoria;
    uint32_t tamanio;
    uint32_t tam_pagina;
    uint32_t cant_marcos;
    t_list* marcos_libres;
    t_list* tablas;
    char* algoritmo;
    uint32_t retardo;
    uint32_t puntero_clock;
} t_memoria_interna;

// FUNCIONES DE INICIALIZACIÓN Y DESTRUCCIÓN
void memory_init(uint32_t tam_memoria, uint32_t tam_pagina, uint32_t retardo, const char* algoritmo);
void memory_destroy(void);

// FUNCIONES DE MANEJO DE TABLAS Y PÁGINAS
t_tabla_paginas* memory_get_tabla(const char* file_tag);
t_pagina* memory_buscar_pagina(const char* file_tag, uint32_t nro_pagina);
t_pagina* memory_cargar_pagina(const char* file_tag, uint32_t nro_pagina, void* contenido);

// FUNCIONES DE ACCESO A MEMORIA
void* memory_leer(const char* file_tag, uint32_t nro_pagina);
void memory_escribir(const char* file_tag, uint32_t nro_pagina, void* contenido);

// FUNCIONES DE REEMPLAZO Y SINCRONIZACIÓN
t_pagina* memory_elegir_victima(void);
void memory_reemplazar_pagina(t_pagina* victima, const char* nuevo_file_tag, uint32_t nuevo_nro_pagina, void* contenido);
void memory_sincronizar_storage(t_pagina* pagina);

// FUNCIONES AUXILIARES
void* memory_get_marco_ptr(uint32_t marco);
uint64_t memory_timestamp(void);

#endif
