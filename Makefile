CXX ?= g++
CPPFLAGS += -Isrc -DASIO_STANDALONE
CXXFLAGS ?= -O2 -g0
CXXFLAGS += -std=c++20 -Wall -Wextra -Wpedantic -pthread
LDLIBS += -lssl -lcrypto -pthread
OBJECTS = build/main.o build/config.o build/network.o build/replica.o build/client.o build/ingress.o build/shab_client.o build/shabdiz.o build/iths.o build/distributed.o build/forget_it.o build/pbft.o

.PHONY: all test clean
all: build/bench

build/bench: $(OBJECTS)
	$(CXX) $(LDFLAGS) $^ $(LDLIBS) -o $@

build/shab_client.o: src/stellar/shab_client.cpp | build
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -MMD -MP -c $< -o $@

build/%.o: src/%.cpp | build
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -MMD -MP -c $< -o $@

build/test_%: tests/%.cpp | build
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -UNDEBUG -MMD -MP $< $(LDLIBS) -o $@

build:
	mkdir -p $@

test: build/test_workload build/bench build/test_shabdiz build/test_forgetit build/test_multishot build/test_tetra_rules build/test_pbft build/test_iths
	build/test_iths
	build/test_workload
	build/test_shabdiz
	build/test_forgetit
	build/test_multishot
	build/test_tetra_rules
	build/test_pbft
	python3 tests/loopback.py

clean:
	rm -rf build

-include build/*.d
