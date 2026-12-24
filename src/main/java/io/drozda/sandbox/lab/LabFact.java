package io.drozda.sandbox.lab;

/** Something that really happened: reported by a client callback, the broker or the engine itself. */
public record LabFact(long seq, long atMs, String type, String actor, String text, String level) {
}
