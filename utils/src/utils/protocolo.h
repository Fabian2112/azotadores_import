#ifndef PROTOCOLO_H
#define PROTOCOLO_H

#include <stdint.h>
#include <stdlib.h>

typedef enum {
    HANDSHAKE_WORKER,
    HANDSHAKE_STORAGE,
    HANDSHAKE_MASTER,
    CONFIRMATION,
    GET_BLOCK_SIZE,
    BLOCK_SIZE,
    ASSIGN_QUERY,
    DESALOJO
} op_code;

typedef struct {
    op_code codigo_operacion;
    void* buffer;
    uint32_t size;
} t_paquete;

// Crear paquete
t_paquete* crear_paquete(op_code codigo);

// Agregar datos a un paquete
void agregar_a_paquete(t_paquete* paquete, void* data, uint32_t size);

// Enviar paquete
void enviar_paquete(t_paquete* paquete, int socket_fd);

// Recibir paquete
t_paquete* recibir_paquete(int socket_fd);

// Liberar memoria
void eliminar_paquete(t_paquete* paquete);

// Recibir sólo el código de operación
int recibir_operacion(int socket_fd);

#endif
