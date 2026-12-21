package io.keychain.queue;

enum Priority {
    HIGH(0), MEDIUM(1), LOW(2);

    final int rank;

    Priority(int rank) {
        this.rank = rank;
    }
}
