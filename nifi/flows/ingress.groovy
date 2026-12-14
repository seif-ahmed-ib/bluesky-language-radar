import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.databind.ObjectMapper
import groovy.json.JsonOutput
import java.nio.ByteBuffer
import java.nio.charset.CodingErrorAction
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Paths
import java.nio.file.StandardOpenOption
import java.security.MessageDigest
import java.time.Instant
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

// Stock JSONPath cannot enforce duplicate JSON keys, lexical integers or private HMAC.
def json = new ObjectMapper().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                             .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
def utf8 = StandardCharsets.UTF_8
def maxTime = 4102444799999999L
def collection = 'app.bsky.feed.post'
def incoming = session.get()
if (!incoming) return
def prop = { name -> binding.variables.get(name)?.getValue() }
def read = { file, limit ->
    file.read().withCloseable { input ->
        byte[] bytes = input.readNBytes(limit + 1)
        if (bytes.length > limit) throw new IllegalArgumentException('input_too_large')
        bytes
    }
}
def parse = { byte[] bytes ->
    def decoder = utf8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                                   .onUnmappableCharacter(CodingErrorAction.REPORT)
    def result = json.readValue(decoder.decode(ByteBuffer.wrap(bytes)).toString(), Object)
    if (!(result instanceof Map)) throw new IllegalArgumentException('invalid_type')
    result
}
def positiveTime = { value, long reference ->
    if (!(value instanceof Long || value instanceof Integer) || value <= 0 || value > maxTime ||
            value > reference + 60000000L) throw new IllegalArgumentException('invalid_time')
    value
}
def requiredString = { value, reason ->
    if (!(value instanceof String) || value.isEmpty() || !utf8.newEncoder().canEncode(value)) {
        throw new IllegalArgumentException(reason)
    }
    value
}
def sha = { byte[] value -> MessageDigest.getInstance('SHA-256').digest(value).encodeHex().toString() }
def hmac = { List fields ->
    def path = Paths.get(prop('KeyFile'))
    if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) ||
            Files.getPosixFilePermissions(path).any { it.name().startsWith('GROUP_') || it.name().startsWith('OTHERS_') }) {
        throw new IOException('key_unavailable')
    }
    byte[] key = Files.newInputStream(path).withCloseable { it.readNBytes(33) }
    if (key.length != 32) throw new IOException('key_unavailable')
    def mac = Mac.getInstance('HmacSHA256')
    mac.init(new SecretKeySpec(key, 'HmacSHA256'))
    fields.each { field ->
        byte[] value = field.getBytes(utf8)
        mac.update(ByteBuffer.allocate(4).putInt(value.length).array())
        mac.update(value)
    }
    mac.doFinal().encodeHex().toString()
}
def clockUs = {
    def clock = Instant.now()
    clock.epochSecond * 1000000L + clock.nano.intdiv(1000)
}
def reject = { reason ->
    incoming.write('UTF-8', '{"kind":"missing","collection":"missing","operation":"missing","tags":[]}')
    incoming.'blr.reason' = reason
    REL_SUCCESS << incoming
}

try {
    if (prop('Task') == 'cleanup') {
        def claim = incoming.'blr.claim'
        if (claim) {
            def pending = Paths.get(prop('ReadyDir')).toAbsolutePath().normalize().parent.resolve('pending')
            def path = Paths.get(claim).toAbsolutePath().normalize()
            if (path.parent != pending) throw new IOException('invalid_claim_path')
            Files.deleteIfExists(path)
        }
        session.remove(incoming)
        return
    }

    if (prop('Task') == 'split_replay') {
        byte[] data = read(incoming, 16 * 1024 * 1024)
        def manifestPath = Paths.get(prop('Manifest'))
        byte[] manifestBytes = Files.newInputStream(manifestPath).withCloseable { it.readNBytes(8193) }
        if (manifestBytes.length > 8192) throw new IOException('manifest_size')
        def manifest = parse(manifestBytes)
        def fields = ['session','provenance','endpoint','capture_start_us','capture_end_us','record_count',
                      'records_per_second','minimization','sha256','access_and_retention'] as Set
        def digest = sha(data)
        int lineCount = 0
        for (byte value : data) {
            if (value == 10) lineCount++
        }
        if (manifest.keySet() != fields || !(manifest.provenance == 'synthetic' ||
                (manifest.provenance == 'genuine' && prop('AllowGenuineReplay') == 'true')) ||
                !['session','endpoint','minimization','access_and_retention'].every {
                    manifest[it] instanceof String && !manifest[it].isEmpty()
                } || !(manifest.record_count instanceof Integer) || manifest.record_count < 1 || manifest.record_count > 1000 ||
                manifest.record_count != lineCount || manifest.sha256 != digest || data.length == 0 ||
                data[data.length - 1] != 10 ||
                !(manifest.records_per_second instanceof Number) || manifest.records_per_second < 0 ||
                !Double.isFinite(manifest.records_per_second.doubleValue())) {
            throw new IOException('manifest_invalid')
        }
        long end = positiveTime(manifest.capture_end_us, maxTime)
        if (positiveTime(manifest.capture_start_us, maxTime) > end) throw new IOException('manifest_time')
        int index = 0
        int start = 0
        for (int offset = 0; offset < data.length; offset++) {
            if (data[offset] != 10) continue
            def line = session.create(incoming)
            byte[] value = Arrays.copyOfRange(data, start, offset)
            line.write { out -> out.write(value) }
            line.'blr.lane' = 'recorded'
            line.'blr.digest' = digest
            line.'blr.line' = (++index).toString()
            line.'blr.reference' = end.toString()
            REL_SUCCESS << line
            start = offset + 1
        }
        session.remove(incoming)
        return
    }

    if (prop('Task') == 'finish') {
        def carrier = parse(read(incoming, 128 * 1024))
        def lane = incoming.'blr.lane'
        // UpdateAttribute has already lowercased and removed all regional subtags.
        def normalized = json.readValue(incoming.'blr.primary.tags', List)
        if (!normalized || normalized.any { !(it instanceof String) || !(it ==~ /[a-z]{2,3}/) }) {
            throw new IOException('invalid_normalized_tags')
        }
        def distinct = new LinkedHashSet(normalized).toList()
        incoming.'blr.capped.tags' = Math.max(0, distinct.size() - 3).toString()
        def identity = carrier.identity
        if (lane == 'live') identity = hmac(['blr-event-id-v1', carrier.did, collection, carrier.rkey, 'create'])
        if (!identity) throw new IOException('identity_unavailable')
        incoming.'blr.identity' = "${prop('Profile')}:${lane}:${identity}".toString()
        incoming.write('UTF-8', JsonOutput.toJson([schema_version: Integer.parseInt(prop('SchemaVersion')),
                                      event_time_us: carrier.time_us, languages: distinct.take(3), source_mode: lane]))
        REL_SUCCESS << incoming
        return
    }

    if (prop('Task') == 'minimize') {
        def carrier = parse(read(incoming, 128 * 1024))
        if (incoming.'blr.lane' != 'live' || !(incoming.'blr.transport' == 'synthetic' ||
                (incoming.'blr.transport' == 'genuine' && prop('AllowGenuineCapture') == 'true'))) {
            throw new IOException('capture_not_allowed')
        }
        // Only accepted, vetted tag candidates and the original timestamp enter the artifact.
        incoming.write('UTF-8', JsonOutput.toJson([kind:'commit', time_us:carrier.time_us,
                                  commit:[collection:collection, operation:'create', record:[langs:carrier.tags]]]) + '\n')
        incoming.'blr.capture.provenance' = incoming.'blr.transport'
        REL_SUCCESS << incoming
        return
    }

    if (prop('Task') == 'seal') {
        byte[] data = read(incoming, 16 * 1024 * 1024)
        int count = 0
        for (byte value : data) { if (value == 10) count++ }
        if (count < 1 || count > 1000 || data[data.length - 1] != 10) throw new IOException('capture_size')
        def provenance = incoming.'blr.capture.provenance'
        if (!(provenance in ['synthetic','genuine'])) throw new IOException('capture_provenance')
        long end = clockUs()
        // A merged FlowFile's entry date starts at the merge. Its lineage starts at source intake.
        long start = Math.min(end, incoming.getLineageStartDate() * 1000L)
        def captureId = 'blr-' + UUID.randomUUID().toString()
        incoming.filename = captureId + '.jsonl'
        incoming.'blr.capture.manifest' = JsonOutput.toJson([
            session:captureId, provenance:provenance,
            endpoint:prop(provenance == 'genuine' ? 'GenuineEndpoint' : 'CaptureEndpoint'), capture_start_us:start,
            capture_end_us:end, record_count:count, records_per_second:count * 1000000.0 / Math.max(1L, end-start),
            minimization:'I03 accepted post allowlist; vetted language candidates only', sha256:sha(data),
            access_and_retention:'owner-only local capture; retain according to D08/D09'
        ])
        REL_SUCCESS << incoming
        return
    }

    if (prop('Task') == 'manifest') {
        def name = incoming.filename
        if (!(name ==~ /blr-[0-9a-f-]+\.jsonl/) || !incoming.'blr.capture.manifest') throw new IOException('manifest_missing')
        incoming.write('UTF-8', incoming.'blr.capture.manifest')
        incoming.filename = name.replaceFirst(/\.jsonl$/, '.manifest.json')
        REL_SUCCESS << incoming
        return
    }

    def lane = incoming.'blr.lane'
    byte[] queued
    if (lane == 'manual') {
        // GetFile retains the source. Claim it before processing and keep the private copy until ack.
        def ready = Paths.get(prop('ReadyDir')).toAbsolutePath().normalize()
        def pending = ready.parent.resolve('pending')
        Files.createDirectories(pending)
        def name = incoming.filename
        if (!name || Paths.get(name).fileName.toString() != name || !name.endsWith('.json')) {
            throw new IllegalArgumentException('invalid_identity')
        }
        def source = ready.resolve(name)
        def claim = pending.resolve(name)
        try {
            if (!Files.isRegularFile(source, LinkOption.NOFOLLOW_LINKS)) {
                if (Files.exists(source, LinkOption.NOFOLLOW_LINKS)) throw new IOException('manual_source_invalid')
                session.remove(incoming) // GetFile previously saw the same ready name before claim.
                return
            }
            Files.createLink(claim, source)
            // Oversized work also retains both names for operator inspection.
            try { queued = read(incoming, 128 * 1024) } catch (IllegalArgumentException ignored) {
                throw new IOException('manual_claim_size')
            }
            byte[] claimed = Files.newInputStream(claim, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)
                                  .withCloseable { it.readNBytes(128 * 1024 + 1) }
            if (!Files.isSameFile(claim, source) || !MessageDigest.isEqual(queued, claimed)) {
                // The operator retains both names on uncertainty. Neither copy is published.
                throw new IOException('manual_claim_mismatch')
            }
            Files.delete(source)
            incoming.'blr.claim' = claim.toString()
        } catch (java.nio.file.FileAlreadyExistsException ignored) {
            // A retained claim owns this UUID, including uncertain deliveries after restart.
            session.remove(incoming)
            return
        }
    } else {
        queued = read(incoming, 128 * 1024)
    }

    def event
    try {
        event = parse(queued)
    } catch (Exception ignored) {
        reject('invalid_json')
        return
    }
    long now = clockUs()
    def timeUs, candidates, identity, did, rkey
    def carrier = [kind:'missing', collection:'missing', operation:'missing', tags:[]]
    if (lane != 'manual') {
        // Expose only bounded routing labels. JSONPath and the native router make the decision.
        def label = { value, allowed ->
            if (!(value instanceof String) || !value || !utf8.newEncoder().canEncode(value)) return 'missing'
            value in allowed ? value : 'other'
        }
        carrier.kind = label(event.kind, ['commit','identity','account'])
        if (event.commit instanceof Map) {
            carrier.collection = label(event.commit.collection, [collection, 'app.bsky.actor.profile'])
            carrier.operation = label(event.commit.operation, ['create','update','delete'])
        }
    }
    try {
        if (lane == 'manual') {
            if (event.keySet() != (['submission_id','time_us','langs'] as Set)) throw new IllegalArgumentException('invalid_type')
            def id = requiredString(event.submission_id, 'invalid_identity')
            UUID uuid
            try { uuid = UUID.fromString(id) } catch (IllegalArgumentException ignored) {
                throw new IllegalArgumentException('invalid_identity')
            }
            if (uuid.version() != 4 || uuid.variant() != 2 || uuid.toString() != id || incoming.filename != "${id}.json".toString()) {
                throw new IllegalArgumentException('invalid_identity')
            }
            timeUs = positiveTime(event.time_us, now)
            candidates = event.langs
            identity = id
        } else {
            if (lane == 'recorded') {
                def replayCommit = event.commit instanceof Map ? event.commit : [:]
                def replayRecord = replayCommit.record instanceof Map ? replayCommit.record : [:]
                if (!event.keySet().every { it in ['kind','time_us','commit'] } ||
                        !replayCommit.keySet().every { it in ['collection','operation','record'] } ||
                        !replayRecord.keySet().every { it == 'langs' } ||
                        (replayRecord.langs instanceof List && !replayRecord.langs.every { it == null || it instanceof String })) {
                    throw new IllegalArgumentException('invalid_minimized_shape')
                }
            }
            if (!(event.commit instanceof Map)) throw new IllegalArgumentException('invalid_type')
            def commit = event.commit
            if (lane == 'live') {
                did = requiredString(event.did, 'invalid_identity')
                rkey = requiredString(commit.rkey, 'invalid_identity')
                long reference = prop('Reference') ? Long.parseLong(prop('Reference')) : now
                timeUs = positiveTime(event.time_us, reference)
            } else if (lane == 'recorded') {
                if (!(incoming.'blr.digest' ==~ /[0-9a-f]{64}/) || !(incoming.'blr.line' ==~ /[1-9][0-9]*/)) {
                    throw new IllegalArgumentException('invalid_identity')
                }
                identity = "${incoming.'blr.digest'}:${incoming.'blr.line'}"
                timeUs = positiveTime(event.time_us, Long.parseLong(incoming.'blr.reference'))
            } else {
                throw new IllegalArgumentException('invalid_type')
            }
            if (!(commit.record instanceof Map)) throw new IllegalArgumentException('invalid_type')
            candidates = commit.record.containsKey('langs') ? commit.record.langs : []
        }
        if (!(candidates instanceof List)) throw new IllegalArgumentException('invalid_type')
        def vetted = []
        int invalid = 0
        candidates.each { item ->
            if (!(item instanceof String) || !(item ==~ /[\x00-\x7f]*/)) { invalid++; return }
            def tag = item.replaceAll(/^[ \t\r\n]+|[ \t\r\n]+$/, '')
            if (!(tag ==~ /(?i)[a-z]{2,3}(?:[-_][a-z0-9]{1,8})*/) || tag ==~ /(?i)(?:und|zxx)(?:[-_].*)?/) {
                invalid++; return
            }
            vetted.add(tag)
        }
        incoming.'blr.invalid.tags' = invalid.toString()
        carrier.tags = vetted
        carrier.time_us = timeUs
        if (lane == 'live') {
            // Private and transient in content only. JSONPath never extracts these fields.
            carrier.did = did
            carrier.rkey = rkey
        } else {
            carrier.identity = identity
        }
        incoming.'blr.types.ok' = 'true'
    } catch (IllegalArgumentException error) {
        def code = error.message
        incoming.'blr.reason' = code in ['invalid_type','invalid_time','invalid_identity','invalid_minimized_shape'] ? code : 'invalid_type'
    }
    incoming.write('UTF-8', JsonOutput.toJson(carrier))
    REL_SUCCESS << incoming
} catch (IllegalArgumentException error) {
    if (prop('Task') == 'prepare') {
        def code = error.message
        reject(code in ['invalid_json','invalid_type','invalid_time','invalid_identity','invalid_minimized_shape'] ? code : 'invalid_type')
    } else {
        incoming.'blr.reason' = 'adapter_recovery'
        REL_FAILURE << incoming
    }
} catch (Exception ignored) {
    incoming.'blr.reason' = 'adapter_recovery'
    REL_FAILURE << incoming
}
