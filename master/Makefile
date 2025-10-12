# ==============================
#  Makefile del módulo MASTER
# ==============================

PROJECT = master
BUILD_DIR = obj
SRC_DIR = src
BIN_DIR = bin

# ------------------------------
# Paths a otros módulos
# ------------------------------
UTILS_DIR = ../utils

# ------------------------------
# Compilador y flags
# ------------------------------
CC = gcc
CFLAGS = -g -Wall -Wextra -DDEBUG \
         -I$(SRC_DIR) \
         -I$(UTILS_DIR)/include \
         -I./include \
         -I/usr/local/include

LDFLAGS = -L$(UTILS_DIR)/lib -L/usr/local/lib
LIBS = -lutils -lpthread

# ------------------------------
# Archivos fuente y objetos
# ------------------------------
SRCS = $(wildcard $(SRC_DIR)/*.c)
OBJS = $(SRCS:$(SRC_DIR)/%.c=$(BUILD_DIR)/%.o)

# ------------------------------
# Target principal
# ------------------------------
all: $(BIN_DIR)/$(PROJECT)

# ------------------------------
# Enlace final
# ------------------------------
$(BIN_DIR)/$(PROJECT): $(OBJS)
	@mkdir -p $(BIN_DIR)
	@echo "🔧 Enlazando $(PROJECT)..."
	$(CC) $(OBJS) -o $@ $(LDFLAGS) $(LIBS)

# ------------------------------
# Compilación de objetos
# ------------------------------
$(BUILD_DIR)/%.o: $(SRC_DIR)/%.c
	@mkdir -p $(BUILD_DIR)
	@echo "🧩 Compilando $<..."
	$(CC) $(CFLAGS) -c $< -o $@

# ------------------------------
# Limpieza
# ------------------------------
clean:
	@echo "🧹 Limpiando archivos generados..."
	rm -rf $(BUILD_DIR) $(BIN_DIR)

# ------------------------------
# Dependencia: compilar utils primero
# ------------------------------
.PHONY: all clean utils

utils:
	@$(MAKE) -C $(UTILS_DIR)

# Compilar todo el proyecto (utils + master)
rebuild: clean utils all
