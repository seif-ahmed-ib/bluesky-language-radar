// Runs the actual WP02 cache script in one Groovy engine with synthetic FlowFile attributes.
class TestSession {
    Map flowFile
    Map get() { flowFile }
}

def script = new GroovyShell().parse(new File('nifi/flows/deduplicate.groovy'))
def tested = { token, capacity = '2', ttl = '120' ->
    def flowFile = ['blr.identity': token]
    def passed = []
    def failed = []
    script.binding = new Binding([session: new TestSession(flowFile: flowFile), Capacity: [value: capacity],
                                  AgeSeconds: [value: ttl], REL_SUCCESS: passed, REL_FAILURE: failed])
    script.run()
    assert passed.size() + failed.size() == 1
    if (failed) return failed.first()['blr.reason']
    assert passed.first()['blr.identity'] == null
    passed.first()['blr.disposition']
}

assert tested('run:live:A') == 'admitted'
assert tested('run:live:A') == 'duplicate'
assert tested('run:manual:A') == 'admitted'
assert tested('run:live:B') == 'admitted'
assert tested('run:live:A') == 'admitted' // Oldest key exceeded capacity.
assert tested('run:recorded:X', '2', '1') == 'admitted'
assert tested('run:recorded:X', '2', '1') == 'duplicate'
Thread.sleep(1100)
assert tested('run:recorded:X', '2', '1') == 'admitted'
assert tested('run:live:C', '0') == 'cache_pending'
println 'PASS cache namespace, pending classification, repeat suppression, capacity and expiry.'
