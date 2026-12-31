package com.portfolio.transactions.consumer.entity;

/**
 * Lifecycle states of a failed event stored for recovery.
 */
public enum DltEventStatus {

    // Event is waiting for operator investigation or replay.
    PENDING,

    // Event was successfully published back to the original topic.
    REPLAYED,

    // An attempt to publish the event for replay failed.
    REPLAY_FAILED
}