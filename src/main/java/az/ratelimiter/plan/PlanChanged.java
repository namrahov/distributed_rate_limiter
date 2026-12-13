package az.ratelimiter.plan;

/**
 * The event every gateway receives when a user's plan changes.
 *
 * <p>The plan, not a limit: each endpoint has its own limit per plan (application.yml), and those belong to the
 * gateways' configuration, not to the subscription data.
 *
 * @param version the user_plan row's version after the change. A gateway keeps the highest version it has seen, so an
 *                event that arrives late (a retry, a replay, a slow outbox run) cannot undo a newer change.
 */
public record PlanChanged(long userId, String plan, long version) {
}
