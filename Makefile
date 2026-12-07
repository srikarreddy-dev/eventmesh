.PHONY: test run clean

MAIN := $(shell find src/main/java -name '*.java')
TEST := $(shell find src/test/java -name '*.java')

test:
	mkdir -p build/classes
	javac -d build/classes $(MAIN) $(TEST)
	java -cp build/classes dev.srikar.eventmesh.EventMeshTest

run:
	mkdir -p build/classes
	javac -d build/classes $(MAIN)
	java -cp build/classes dev.srikar.eventmesh.EventMeshCli build/events.journal

clean:
	rm -rf build
