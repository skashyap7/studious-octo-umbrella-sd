# System Design Document: Globally Distributed Rate Limiter

This one-pager outlines the end-to-end production architecture for a highly scalable, low-latency distributed rate limiter capable of handling millions of requests per second across multiple geographical regions.

---

## 1. Requirements

### Functional Requirements

* **Accurate Throttling:** Limit incoming API requests per unique identifier (e.g., Client IP, User ID, API Key).
* **Smooth Traffic Enforcement:** Gracefully handle short, legitimate bursts while blocking sustained abuse.
* **Informative Responses:** Return `HTTP 429 Too Many Requests` along with a standard `Retry-After` header when thresholds are breached.

### Non-Functional Requirements

* **Low Latency Impact:** The rate-limiting check must happen at the edge proxy layer, consuming sub-millisecond ($\le 1\text{ ms}$) execution overhead.
* **High Availability & Fault Tolerance:** If the global rate-limiting datastore experiences a partial outage, the system must fail-open rather than completely blocking legitimate application traffic.
* **Accuracy vs. Performance Balance:** Accept eventual consistency across continents to preserve the global p99 latency SLA.

---

## 2. High-Level Architecture: Two-Tiered Memory Topography

To satisfy both microsecond local performance and global synchronization, the architecture utilizes a hybrid approach dividing workloads between local application RAM and a centralized caching tier.

```
                      +-------------------+
                      |   Incoming HTTP   |
                      +---------+---------+
                                |
                                v
               +---------------------------------+
               |        API Gateway Layer        |
               |                                 |
               |  Tier 1: Local Java Memory      |
               |  (Fastest Check via NanoTime)   |
               +----------------+----------------+
                                |
                   (Sync State Asynchronously)
                                |
                                v
               +---------------------------------+
               |       Global Cache Layer        |
               |                                 |
               |  Tier 2: Shared Redis Hash      |
               |  (Cross-Region Sync via Epoch)  |
               +---------------------------------+

```

### Tier 1: Local Application Memory (Java `BucketRef`)

* **Role:** Acts as the primary front-line defense directly within the API Gateway instance (e.g., Envoy, Zuul, Spring Cloud Gateway).
* **Mechanics:** Evaluates rapid-fire requests locally in under a microsecond ($\approx 100\text{ ns}$) using fine-grained, lock-free concurrency tools like Java’s `AtomicReference` and localized CAS (Compare-And-Swap) operations.
* **Time Anchor:** Relies strictly on `System.nanoTime()`, which measures physical elapsed durations relative to a fixed CPU origin point rather than calendar time.

### Tier 2: Global Shared Datastore (Redis Hash)

* **Role:** Serves as the global source of truth coordinating cross-region quotas.
* **Structure:** Stored as a **Redis Hash** (`ratelimit:client_id:<id>`) avoiding fat JSON strings.
* **Fields:** * `tokens` (Float): Current fractional capacity.
* `last_updated_epoch` (Long): The universal UTC wall-clock timestamp of the last mutation.
* `max_capacity` (Float): Maximum permitted bucket count.


* **Lifecycle:** A Time-To-Live (TTL) expiration of 1 hour is stamped on the key to prevent memory leaks from inactive clients.

---

## 3. Algorithm Selection: Token Bucket vs. Sliding Window Log

| Parameter | Sliding Window Log | Token Bucket (Monotonic) |
| --- | --- | --- |
| **Storage Overhead** | High ($O(N)$ space per user to save every request timestamp). | Low ($O(1)$ constant space for counter + single time field). |
| **Computation Complexity** | High (Requires scanning and evicting expired elements on every single check). | Low (Calculated lazily via simple $O(1)$ mathematical formulas). |
| **Distributed Replication** | Highly complex to replicate absolute array states across data centers. | Simple to serialize and replicate single numeric states asynchronously. |
| **Clock Drift Sensitivity** | **Extremely Vulnerable:** A wall-clock shift alters window bounds, corrupting historical data. | **Highly Resilient:** Relies on elapsed monotonic duration offsets to add tokens. |

**Verdict:** The **Token Bucket** is selected due to its constant-space property, lazy $O(1)$ calculation efficiency, and its organic ability to handle time tracking seamlessly in distributed systems.

---

## 4. Solving the Realities of Distributed Systems

### Concurrency Race Conditions

When multiple simultaneous requests from a single client land on separate gateway servers at the exact same microsecond, they can trigger dirty reads against the counter.

* **Solution:** Instead of utilizing heavy distributed locks (e.g., Redlock) which increase processing latency and lock contention, execution logic is bundled inside a **Redis Lua Script**. Redis runs Lua operations single-threaded and sequentially, ensuring that the read, calculate, and decrement steps execute with absolute atomicity.

### Multi-Region Replication Lag

* **Problem:** True multi-region active-active clusters encounter a speed-of-light delay ($\approx 100\text{ ms}$) when syncing databases across continents.
* **Mitigation:** The system operates under a **Soft-Limit Cap**. Quotas are partitioned across regional clusters deterministically according to historical client load (e.g., allocating 80% capacity to the primary active traffic zone, and 20% to standby nodes). Asynchronous state pushes occur in the background, minimizing network hops during request evaluation.

### Clock Drift Mitigation

Because server motherboards drift and network NTP corrections cause wall clocks (`System.currentTimeMillis()`) to unexpectedly jump backward or forward, the system decouples its metrics:

1. **Cross-Machine Transit:** Universal Unix Epoch Milliseconds are only used to establish standard check-in points during cross-region background database syncs.
2. **Local Evaluation:** Once a region ingests the global state, it maps that state directly to a local, relative monotonic clock counter via `System.nanoTime()`. Any subsequent check ignores absolute time entirely, measuring strictly the *physical elapsed duration* since the previous event to calculate token generation.

---

## 5. Production-Ready Code Implementation

This Java implementation uses an optimistic, lock-free **CAS (Compare-And-Swap) loop** via `AtomicReference` combined with `System.nanoTime()` to guarantee thread safety and total immunity to wall-clock drift.

```java
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

public class MonotonicTokenBucketLimiter {
    
    // Internal immutable snapshot representing a user's bucket state
    private static class BucketState {
        final double tokens;
        final long lastRefillNanoTime;

        BucketState(double tokens, long lastRefillNanoTime) {
            this.tokens = tokens;
            this.lastRefillNanoTime = lastRefillNanoTime;
        }
    }

    private final ConcurrentHashMap<String, AtomicReference<BucketState>> userBuckets = new ConcurrentHashMap<>();
    
    private final double maxCapacity;
    private final double tokensPerNano;

    public MonotonicTokenBucketLimiter(double maxCapacity, double tokensPerSecond) {
        this.maxCapacity = maxCapacity;
        this.tokensPerNano = tokensPerSecond / 1_000_000_000.0; // Token generation rate per nanosecond
    }

    /**
     * Evaluates whether a request from a specific client can be permitted.
     */
    public boolean allowRequest(String clientId) {
        long currentNanoTime = System.nanoTime(); // Safe from OS calendar clock drift

        // Thread-safe atomic initialization if the user has no active tracking state
        AtomicReference<BucketState> bucketRef = userBuckets.computeIfAbsent(
            clientId, k -> new AtomicReference<>(new BucketState(maxCapacity, currentNanoTime))
        );

        // Optimistic Concurrency Loop (Lock-Free)
        while (true) {
            BucketState currentState = bucketRef.get();
            long elapsedNanos = currentNanoTime - currentState.lastRefillNanoTime;
            
            // Handle edge case where CPU instructions cross boundaries out of sequence
            if (elapsedNanos < 0) elapsedNanos = 0; 

            // Lazily calculate tokens accumulated based on exact duration passed
            double generatedTokens = elapsedNanos * tokensPerNano;
            double updatedTokens = Math.min(maxCapacity, currentState.tokens + generatedTokens);

            // Gatekeeper check: Must have at least 1.0 complete token to pass
            if (updatedTokens >= 1.0) {
                BucketState nextState = new BucketState(updatedTokens - 1.0, currentNanoTime);
                
                // Atomically update state if no other thread beat us to the update
                if (bucketRef.compareAndSet(currentState, nextState)) {
                    return true; // Token debited, permit request
                }
            } else {
                return false; // Threshold crossed, reject request (HTTP 429)
            }
        }
    }
}

```
