#ifndef PROTOCOLO_H
#define PROTOCOLO_H

#include<stdio.h>
#include<stdlib.h>
#include<signal.h>
#include<unistd.h>
#include<sys/socket.h>
#include<netdb.h>
#include<string.h>
#include<commons/log.h>

typedef enum {
    HANDSHAKE_WORKER,
    HANDSHAKE_STORAGE,
    HANDSHAKE_MASTER,
    CONFIRMATION,
    GET_BLOCK_SIZE,
    BLOCK_SIZE,
    ASSIGN_QUERY,
    DESALOJO,
    OP_CREATE,
    OP_TRUNCATE,
    OP_WRITE,
    OP_READ,
    OP_TAG,
    OP_COMMIT,
    OP_FLUSH,
    OP_DELETE,
    OP_END,
    OP_OK
} op_code;

// struct Paquete
typedef struct {
    op_code codigo_operacion;
    void* buffer;
    uint32_t size;
} t_paquete;

// struct Buffer
typedef struct
{
	int size;
	void* stream;
} t_buffer;

// struct Query
typedef struct {
    uint32_t id;
    char* path;
    uint32_t pc;
} t_query;

// Crear conexion
int crear_conexion(char *ip, char* puerto);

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

// Liberar conexion
void liberar_conexion(int socket_cliente);

#endif
