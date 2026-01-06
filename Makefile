CC      ?= cc
CFLAGS  ?= -O2 -g
WARN     = -Wall -Wextra -Wpedantic -Wshadow -Wstrict-prototypes -Wmissing-prototypes -Wvla
B       ?= build
ALL_CFLAGS = -std=c11 -D_GNU_SOURCE -D_DARWIN_C_SOURCE -Iinclude -Isrc $(WARN) $(CFLAGS) $(SAN) -pthread -MMD -MP
LIB_OBJ = $(patsubst src/%.c,$(B)/%.o,$(wildcard src/*.c)) $(B)/switch.o
BINS    = $(B)/test $(B)/httpd $(B)/chat $(B)/loadgen $(B)/bench

all: $(B)/libstrand.a $(BINS)

$(B)/libstrand.a: $(LIB_OBJ)
	$(AR) rcs $@ $^
$(B)/%.o: src/%.c | $(B)
	$(CC) $(ALL_CFLAGS) -c $< -o $@
$(B)/%.o: src/%.S | $(B)
	$(CC) $(SAN) -c $< -o $@
$(B)/%: tests/%.c $(B)/libstrand.a
	$(CC) $(ALL_CFLAGS) $< $(B)/libstrand.a -lm -o $@
$(B)/%: examples/%.c $(B)/libstrand.a
	$(CC) $(ALL_CFLAGS) $< $(B)/libstrand.a -o $@
$(B)/%: tools/%.c $(B)/libstrand.a
	$(CC) $(ALL_CFLAGS) $< $(B)/libstrand.a -o $@
$(B):
	mkdir -p $@

test: all
	$(B)/test
	sh tests/examples.sh $(B)
asan:
	$(MAKE) test B=build-asan CFLAGS="-O1 -g -fno-omit-frame-pointer" SAN="-fsanitize=address,undefined -fno-sanitize-recover=all"
tsan:
	$(MAKE) test B=build-tsan CFLAGS="-O1 -g" SAN="-fsanitize=thread"
bench: all
	$(B)/bench
clean:
	rm -rf build build-*

-include $(wildcard $(B)/*.d)
.PHONY: all test asan tsan bench clean
