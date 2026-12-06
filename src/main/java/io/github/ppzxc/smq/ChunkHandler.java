package io.github.ppzxc.smq;

@FunctionalInterface
public interface ChunkHandler {

    Settlement handle(Chunk chunk);
}
