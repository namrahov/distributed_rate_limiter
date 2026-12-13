package az.ratelimiter.plan;

/**
 * The Kafka message of a plan change: the change itself plus when it was made, so that each gateway can measure how
 * long the change took to reach it (Q11's inconsistency window).
 *
 * @param changedAtMillis wall-clock time of the change, written in the same transaction; 0 if unknown (old or
 *                        hand-written messages)
 */
public record PlanChangedEvent(long userId, String plan, long version, long changedAtMillis) {

    PlanChanged change() {
        return new PlanChanged(userId, plan, version);
    }
}
