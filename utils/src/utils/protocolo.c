#include "protocolo.h"

int crear_conexion(char *ip, char* puerto)
{
	struct addrinfo hints;
	struct addrinfo *server_info;

	memset(&hints, 0, sizeof(hints));
	hints.ai_family = AF_INET;
	hints.ai_socktype = SOCK_STREAM;
	hints.ai_flags = AI_PASSIVE;

	getaddrinfo(ip, puerto, &hints, &server_info);

	// Creacion de socket.
	int socket_cliente = socket(server_info->ai_family,
								server_info->ai_socktype,
								server_info->ai_protocol);

	// Conexion
	connect(socket_cliente, server_info->ai_addr, server_info->ai_addrlen);

	freeaddrinfo(server_info);

	return socket_cliente;
}

t_paquete* crear_paquete(op_code codigo) {
    t_paquete* paquete = malloc(sizeof(t_paquete));
    paquete->codigo_operacion = codigo;
    paquete->buffer = NULL;
    paquete->size = 0;
    return paquete;
}

void agregar_a_paquete(t_paquete* paquete, void* data, uint32_t size) {
    paquete->buffer = realloc(paquete->buffer, paquete->size + size);
    memcpy(paquete->buffer + paquete->size, data, size);
    paquete->size += size;
}

void enviar_paquete(t_paquete* paquete, int socket_fd) {
    uint32_t total_size = sizeof(op_code) + sizeof(uint32_t) + paquete->size;
    void* stream = malloc(total_size);

    int offset = 0;
    memcpy(stream + offset, &(paquete->codigo_operacion), sizeof(op_code));
    offset += sizeof(op_code);
    memcpy(stream + offset, &(paquete->size), sizeof(uint32_t));
    offset += sizeof(uint32_t);
    memcpy(stream + offset, paquete->buffer, paquete->size);

    send(socket_fd, stream, total_size, 0);
    free(stream);
}

t_paquete* recibir_paquete(int socket_fd) {
    t_paquete* paquete = malloc(sizeof(t_paquete));
    if (recv(socket_fd, &(paquete->codigo_operacion), sizeof(op_code), MSG_WAITALL) <= 0) {
        free(paquete);
        return NULL;
    }

    recv(socket_fd, &(paquete->size), sizeof(uint32_t), MSG_WAITALL);
    paquete->buffer = malloc(paquete->size);
    recv(socket_fd, paquete->buffer, paquete->size, MSG_WAITALL);

    return paquete;
}

void eliminar_paquete(t_paquete* paquete) {
    free(paquete->buffer);
    free(paquete);
}

int recibir_operacion(int socket_fd) {
    op_code codigo;
    if (recv(socket_fd, &codigo, sizeof(op_code), MSG_WAITALL) <= 0)
        return -1;
    return codigo;
}

void liberar_conexion(int socket_cliente)
{
	close(socket_cliente);
}

/*
void crear_buffer(t_paquete* paquete)
{
	paquete->buffer = malloc(sizeof(t_buffer));
	paquete->buffer->size = 0;
	paquete->buffer->stream = NULL;
}
*/

/*
void* serializar_paquete(t_paquete* paquete, int bytes)
{
	void * magic = malloc(bytes);
	int desplazamiento = 0;

	memcpy(magic + desplazamiento, &(paquete->codigo_operacion), sizeof(int));
	desplazamiento+= sizeof(int);
	memcpy(magic + desplazamiento, &(paquete->buffer->size), sizeof(int));
	desplazamiento+= sizeof(int);
	memcpy(magic + desplazamiento, paquete->buffer->stream, paquete->buffer->size);
	desplazamiento+= paquete->buffer->size;

	return magic;
}*/