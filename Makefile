CXX ?= g++
CPPFLAGS += -Isrc -DASIO_STANDALONE
CXXFLAGS ?= -O2 -g0
CXXFLAGS += -std=c++20 -Wall -Wextra -Wpedantic -pthread
LDLIBS += -lssl -lcrypto -pthread

# Mirror the source tree so protocol directories can reuse file names.
SOURCES := $(wildcard src/*.cpp src/*/*.cpp src/protocols/*/*.cpp)
OBJECTS := $(patsubst src/%.cpp,build/%.o,$(SOURCES))
TESTS := $(patsubst tests/%.cpp,build/test_%,$(wildcard tests/*.cpp))

.PHONY: all test clean
all: build/bench

build/bench: $(OBJECTS) Makefile
	$(CXX) $(LDFLAGS) $(OBJECTS) $(LDLIBS) -o $@

# Keep crash instrumentation out of the normal executable, even across incremental builds.
FAILURE_OBJECTS := $(patsubst src/%.cpp,build/failure/%.o,$(SOURCES))
build/bench_failure: $(FAILURE_OBJECTS) Makefile
	$(CXX) $(LDFLAGS) $(FAILURE_OBJECTS) $(LDLIBS) -o $@

build/failure/%.o: src/%.cpp Makefile
	@mkdir -p $(@D)
	$(CXX) $(CPPFLAGS) -DENABLE_CRASH_INJECTION $(CXXFLAGS) -MMD -MP -c $< -o $@

build/%.o: src/%.cpp Makefile
	@mkdir -p $(@D)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -MMD -MP -c $< -o $@

build/test_client: build/client/worker.o
build/test_communication: build/transport/communication.o

build/test_%: tests/%.cpp Makefile
	@mkdir -p $(@D)
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) -UNDEBUG -MMD -MP $< $(filter %.o,$^) $(LDLIBS) -o $@

test: build/bench $(TESTS)
	@set -e; for check in $(TESTS); do echo "$$check"; "$$check"; done
	python3 tests/loopback.py

clean:
	rm -rf build

-include $(OBJECTS:.o=.d) $(FAILURE_OBJECTS:.o=.d) $(TESTS:=.d)
