import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import java.nio.file.Files
import java.nio.file.attribute.PosixFilePermissions

class FixtureFile extends LinkedHashMap {
    byte[] payload
    InputStream read() { new ByteArrayInputStream(payload) }
    void write(String codec, String text) { payload = text.getBytes(codec) }
}

class FixtureSession {
    FixtureFile input
    boolean removed
    FixtureFile get() { input }
    void remove(FixtureFile file) { removed = true }
}

def parser = new JsonSlurper()
def vectors = parser.parse(new File('tests/integration/m02_integration_vectors.json'))
def source = new File('nifi/flows/ingress.groovy').text
def shell = new GroovyShell()
def script = shell.parse(source)
def fixture = Files.createTempDirectory('wp02-ingress-test-')
try {
    def secret = fixture.resolve('synthetic.key')
    Files.write(secret, vectors.hmac.test_only_key_hex.decodeHex())
    Files.setPosixFilePermissions(secret, PosixFilePermissions.fromString('rw-------'))
    def ready = Files.createDirectory(fixture.resolve('ready'))
    def invoke = { file, task, runner = script ->
        def session = new FixtureSession(input: file)
        def passed = []
        def failed = []
        def values = [Task: task, KeyFile: secret.toString(), Profile: 'test', SchemaVersion: '1',
                      Reference: vectors.reference_clock_us.toString(), ReadyDir: ready.toString()]
        runner.binding = new Binding(values.collectEntries { key, value -> [(key):[getValue: { value }]] } +
                                     [session: session, REL_SUCCESS: passed, REL_FAILURE: failed])
        runner.run()
        [passed, session.removed, failed]
    }
    for (def vector : vectors.hmac.vectors) {
        def (_, did, collection, rkey, action) = vector.fields
        def item = new FixtureFile()
        item.'blr.lane' = 'live'
        item.@payload = JsonOutput.toJson([kind: 'commit', did: did, time_us: 1796774401000000L,
                            commit: [collection: collection, rkey: rkey, operation: action,
                                     record: [langs: [' ar ', 'EN-us', 'ar', '???']]]]).getBytes('UTF-8')
        assert invoke(item, 'prepare')[0].size() == 1
        assert parser.parse(item.@payload).tags == ['ar', 'EN-us', 'ar']
        // Exercise the helper using the values NiFi UpdateAttribute supplies in the runtime test.
        item.'blr.primary.tags' = '["ar","en","ar"]'
        assert invoke(item, 'finish')[0].size() == 1
        assert item.'blr.identity' == "test:live:${vector.expected_hmac_sha256}".toString()
        assert parser.parse(item.@payload) == [schema_version: 1, event_time_us: 1796774401000000L,
                                               languages: ['ar', 'en'], source_mode: 'live']
    }
    for (def id : ['00000000-0000-4000-8000-000000000001', '00000000-0000-4000-0000-000000000001']) {
        def item = new FixtureFile()
        item.'blr.lane' = 'manual'
        item.filename = "${id}.json".toString()
        item.@payload = JsonOutput.toJson([submission_id: id, time_us: 1796774401000000L, langs: ['ar']]).getBytes('UTF-8')
        Files.write(ready.resolve(item.filename), item.@payload)
        assert invoke(item, 'prepare')[0].size() == 1
        assert (item.'blr.types.ok' == 'true') == id.contains('-8000-')
        assert Files.isRegularFile(fixture.resolve('pending').resolve(item.filename))
        assert invoke(item, 'cleanup')[1]
        assert !Files.exists(fixture.resolve('pending').resolve(item.filename))
    }
    println 'PASS exact shared HMAC vectors, private projection, RFC UUIDv4 claim and non-RFC rejection.'

    def manual = { index ->
        def id = "00000000-0000-4000-8000-00000000000${index}".toString()
        def item = new FixtureFile()
        item.'blr.lane' = 'manual'
        item.filename = "${id}.json".toString()
        item.@payload = JsonOutput.toJson([submission_id:id, time_us:1796774401000000L, langs:['ar']]).getBytes('UTF-8')
        Files.write(ready.resolve(item.filename), item.@payload)
        item
    }
    def crash = { item, marker ->
        assert source.count(marker) == 1
        def interrupted = shell.parse(source.replace(marker, 'throw new AssertionError((Object) "simulated stop")'))
        try {
            invoke(item, 'prepare', interrupted)
            assert false : 'Interruption injection was bypassed.'
        } catch (AssertionError error) {
            assert error.message == 'simulated stop'
        }
        assert interrupted.binding.REL_SUCCESS.isEmpty()
        assert interrupted.binding.REL_FAILURE.isEmpty()
    }
    def pending = fixture.resolve('pending')
    def first = manual(2)
    crash(first, 'Files.createLink(claim, source)')
    assert Files.exists(ready.resolve(first.filename)) && !Files.exists(pending.resolve(first.filename))
    assert invoke(first, 'prepare')[0].size() == 1
    assert invoke(first, 'cleanup')[1]

    def second = manual(3)
    crash(second, 'Files.delete(source)')
    assert Files.isSameFile(ready.resolve(second.filename), pending.resolve(second.filename))
    assert invoke(second, 'prepare')[1] // Requeued copy is suppressed while the claim is retained.
    assert Files.isSameFile(ready.resolve(second.filename), pending.resolve(second.filename))

    def third = manual(4)
    crash(third, "incoming.'blr.claim' = claim.toString()")
    assert !Files.exists(ready.resolve(third.filename))
    assert Files.readAllBytes(pending.resolve(third.filename)) == third.@payload
    assert invoke(third, 'prepare')[1]
    assert Files.exists(pending.resolve(third.filename))

    def mismatch = manual(5)
    byte[] original = Files.readAllBytes(ready.resolve(mismatch.filename))
    mismatch.@payload = '{}'.getBytes('UTF-8')
    def result = invoke(mismatch, 'prepare')
    assert result[0].isEmpty() && result[2].size() == 1
    assert Files.isSameFile(ready.resolve(mismatch.filename), pending.resolve(mismatch.filename))
    assert Files.readAllBytes(pending.resolve(mismatch.filename)) == original
    println 'PASS simulated claim interruptions 1–3 with real hard links, retained ambiguous claims and queued-byte mismatch hold.'
} finally {
    fixture.toFile().deleteDir()
}
