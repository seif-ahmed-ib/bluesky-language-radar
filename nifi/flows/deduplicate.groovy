import groovy.transform.Field

// The installed network cache exposes no bind address. Keep one bounded map in this NiFi JVM.
@Field static final LinkedHashMap<String, Long> seen = new LinkedHashMap<>()

def record = session.get()
if (!record) return
try {
    String identity = record.'blr.identity'
    int capacity = Integer.parseInt(Capacity.value)
    long age = Long.parseLong(AgeSeconds.value) * 1_000_000_000L
    if (!identity || capacity < 1 || capacity > 10000 || age <= 0) throw new IllegalStateException()
    synchronized (seen) {
        long now = System.nanoTime()
        while (!seen.isEmpty() && now - seen.entrySet().iterator().next().value >= age) {
            seen.remove(seen.keySet().iterator().next())
        }
        if (seen.containsKey(identity)) {
            record.'blr.disposition' = 'duplicate'
        } else {
            if (seen.size() >= capacity) seen.remove(seen.keySet().iterator().next())
            seen.put(identity, now)
            record.'blr.disposition' = 'admitted'
        }
    }
    record.'blr.identity' = null
    REL_SUCCESS << record
} catch (Exception ignored) {
    record.'blr.reason' = 'cache_pending'
    REL_FAILURE << record
}
