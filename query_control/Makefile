# Makefile para Query Control

CC = gcc
CFLAGS = -g -Wall -Wextra -I./include -I../utils/include
LDFLAGS = -lcommons -lpthread -lreadline -lcrypto

# Directorios
SRC_DIR = src
OBJ_DIR = obj
BIN_DIR = bin
INCLUDE_DIR = include
UTILS_DIR = ../utils/src

# Archivos
TARGET = $(BIN_DIR)/query
SOURCES = $(SRC_DIR)/query.c $(UTILS_DIR)/cliente.c $(UTILS_DIR)/server.c
OBJECTS = $(OBJ_DIR)/query.o $(OBJ_DIR)/cliente.o $(OBJ_DIR)/server.o

# Regla principal
all: directories $(TARGET)

# Crear directorios necesarios
directories:
	@mkdir -p $(OBJ_DIR)
	@mkdir -p $(BIN_DIR)

# Compilar el ejecutable
$(TARGET): $(OBJECTS)
	$(CC) $(OBJECTS) -o $(TARGET) $(LDFLAGS)
	@echo "Query Control compilado exitosamente en $(TARGET)"

# Compilar query.c
$(OBJ_DIR)/query.o: $(SRC_DIR)/query.c $(INCLUDE_DIR)/query.h
	$(CC) $(CFLAGS) -c $(SRC_DIR)/query.c -o $(OBJ_DIR)/query.o

# Compilar cliente.c
$(OBJ_DIR)/cliente.o: $(UTILS_DIR)/cliente.c $(UTILS_DIR)/../include/cliente.h
	$(CC) $(CFLAGS) -c $(UTILS_DIR)/cliente.c -o $(OBJ_DIR)/cliente.o

# Compilar server.c
$(OBJ_DIR)/server.o: $(UTILS_DIR)/server.c $(UTILS_DIR)/../include/server.h
	$(CC) $(CFLAGS) -c $(UTILS_DIR)/server.c -o $(OBJ_DIR)/server.o

# Limpiar archivos generados
clean:
	rm -rf $(OBJ_DIR) $(BIN_DIR)
	rm -f query.log
	@echo "Limpieza completada"

# Ejecutar con parámetros por defecto
run: all
	@echo "Ejecutando Query Control con parámetros por defecto..."
	./$(TARGET) config.cfg ../utils/pruebas/query_ejemplo 5

# Ayuda
help:
	@echo "Makefile para Query Control"
	@echo ""
	@echo "Uso:"
	@echo "  make          - Compila el proyecto"
	@echo "  make clean    - Elimina archivos compilados"
	@echo "  make run      - Compila y ejecuta con parámetros por defecto"
	@echo "  make help     - Muestra esta ayuda"
	@echo ""
	@echo "Ejecución manual:"
	@echo "  ./bin/query [archivo_config] [archivo_query] [prioridad]"
	@echo ""
	@echo "Ejemplo:"
	@echo "  ./bin/query config.config ../utils/pruebas/query_ejemplo 5"

.PHONY: all clean run help directories