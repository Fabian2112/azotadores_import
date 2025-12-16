include settings.mk

################################################################################

outname = bin/$(1)

define compile_out
	$(CC) $(CFLAGS) -o "$@" $^ $(IDIRS:%=-I%) $(LIBDIRS:%=-L%) $(RUNDIRS:%=-Wl,-rpath,%) $(LIBS:%=-l%)
endef

define compile_objs
	$(CC) $(CFLAGS) -c -o "$@" $< $(IDIRS:%=-I%)
endef

################################################################################

# Project name
NAME=$(shell pwd | xargs -I{} basename "{}")

# Set compiler and archiver options
CC=gcc
AR=ar
ARFLAGS=rcs
MAKE=make --no-print-directory

# AGREGAR _GNU_SOURCE PARA FUNCIONES GNU (pthread_timedjoin_np)
CFLAGS_BASE = -g -Wall -DDEBUG -D_GNU_SOURCE -fdiagnostics-color=always

# Set prerrequisites - AGREGAR shared.c
SRCS_C += $(shell find src -iname "*.c")
# Remover shared.c de la lista de fuentes regulares si ya está incluido
SRCS_C := $(filter-out src/shared.c, $(SRCS_C))
# Agregar shared.c explícitamente
SRCS_C += src/shared.c
SRCS_H += $(shell find src -iname "*.h") include/worker.h include/queryHelper.h

DEPS = $(foreach SHL,$(SHARED_LIBPATHS),$(SHL:%=%/lib/lib$(notdir $(SHL)).so)) \
	$(foreach STL,$(STATIC_LIBPATHS),$(STL:%=%/lib/lib$(notdir $(STL)).a))

# Set header paths to (-I)nclude
IDIRS += ./include ../utils/include

# Set library paths to (-L)ook
LIBDIRS = $(addsuffix /lib,$(SHARED_LIBPATHS) $(STATIC_LIBPATHS)) /usr/local/lib

# Set shared library paths to be found in runtime (-rpath)
RUNDIRS = $(SHARED_LIBPATHS:%=$(shell pwd)/%/lib)

# Set intermediate objects - AGREGAR shared.o
OBJS = $(patsubst src/%.c,obj/%.o,$(SRCS_C))

# Set output
OUT = $(call outname,$(NAME))

# Set test folder
TESTS_DIR=tests

# Set test prerrequisites
TESTS_C += $(shell find $(TESTS_DIR)/ -iname "*.c" 2> /dev/null)
TESTS_H += $(shell find $(TESTS_DIR)/ -iname "*.h" 2> /dev/null)

# Set test intermediate objects
# Excluir shared.o de los tests si es necesario
TEST_EXCLUDE ?= src/shared.c
TEST_OBJS = $(filter-out $(patsubst src/%.c,obj/%.o,$(TEST_EXCLUDE)), $(OBJS)) \
			$(patsubst $(TESTS_DIR)/%.c,obj/tests/%.o,$(TESTS_C))

# Set test binary targets
TEST = bin/$(NAME)_tests

.PHONY: all
all: debug

# DEBUG: Usar flags base + debugging
.PHONY: debug
debug: CFLAGS = $(CFLAGS_BASE) -DDEBUG -Og
debug: $(OUT)

# RELEASE: Optimización completa
.PHONY: release
release: CFLAGS = $(CFLAGS_BASE) -DNDEBUG -O3
release: $(OUT)

.PHONY: test
test: CFLAGS = $(CFLAGS_BASE) -DDEBUG -Og
test: $(TEST)

.PHONY: clean
clean:
	-rm -rfv $(dir $(TEST) $(OBJS) $(OUT))
	-for dir in $(SHARED_LIBPATHS) $(STATIC_LIBPATHS); do $(MAKE) -C $$dir clean; done

# Regla principal de enlace
$(OUT): $(OBJS) | $(dir $(OUT))
	$(call compile_out)

# Regla para tests
$(TEST): $(TEST_OBJS) $(DEPS) | $(dir $(TEST))
	$(CC) $(CFLAGS) -o "$@" $^ $(IDIRS:%=-I%) $(LIBDIRS:%=-L%) $(RUNDIRS:%=-Wl,-rpath,%) $(LIBS:%=-l%) -lcspecs

# Regla genérica para compilar .c a .o
obj/%.o: src/%.c $(SRCS_H) $(DEPS) | $(dir $(OBJS))
	$(call compile_objs)

# Regla específica para shared.o (opcional, por si necesita flags especiales)
obj/shared.o: src/shared.c include/worker.h include/queryHelper.h | $(dir obj/shared.o)
	$(CC) $(CFLAGS) -c -o "$@" $< $(IDIRS:%=-I%)

# Regla para compilar tests
obj/tests/%.o: $(TESTS_DIR)/%.c $(TESTS_H) | $(dir $(TEST_OBJS))
	@mkdir -pv $(dir $@)
	$(CC) $(CFLAGS) -c -o "$@" $< $(IDIRS:%=-I%)

.SECONDEXPANSION:
$(DEPS): $$(shell find $$(patsubst %lib/,%src/,$$(dir $$@)) -iname "*.c" -or -iname "*.h")
	$(MAKE) -C $(patsubst %lib/,%,$(dir $@)) IDIRS="./src ./src/utils /usr/local/include" 3>&1 1>&2 2>&3 | sed -E 's,(src/)[^ ]+\.(c|h)\:,$(patsubst %lib/,%,$(dir $@))&,' 3>&2 2>&1 1>&3

# Crear directorios necesarios
$(sort $(dir $(OUT) $(OBJS) obj/tests/)):
	mkdir -pv $@

# Dependencias específicas de directorios
$(dir $(OBJS)): | obj
obj:
	mkdir -pv obj

$(dir $(OUT)): | bin
bin:
	mkdir -pv bin