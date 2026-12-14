import groovy.json.JsonSlurper
import org.apache.nifi.attribute.expression.language.Query
import org.apache.nifi.attribute.expression.language.StandardEvaluationContext

def exportFile = new File(args ? args[0] : 'nifi/flows/mode-a-backup.json')
def definition = new JsonSlurper().parse(exportFile)
def flow = definition.flowContents
def processors = flow.processors.collectEntries { [(it.name): it] }
def defaults = definition.parameterContexts[flow.parameterContextName].parameters.collectEntries {
    [(it.name): it.value]
}
def controls = processors['Set capture trial controls']
def router = processors['Filter empty tags and select publish or capture']
def bindings = controls.properties.findAll { key, value -> key.startsWith('blr.') }
assert bindings['blr.publish.genuine'] == '#{Allow genuine publication}'
assert defaults['Allow genuine publication'] == 'false'
assert defaults['Allow genuine capture'] == 'false'
assert defaults['Capture mode'] == 'false'
assert processors['Genuine WebSocket'].scheduledState == 'DISABLED'
assert flow.controllerServices.find { it.name == 'Genuine Jetty client' }.scheduledState == 'DISABLED'
assert router.properties['Routing Strategy'] == 'Route to Property name'

def targets = flow.connections.findAll { it.source.id == router.identifier }.collectEntries {
    it.selectedRelationships.collectEntries { relationship -> [(relationship): it.destination.name] }
}
assert targets == [filtered: 'Count filtered', publish: 'Lowercase tags and keep primary language codes',
                   'capture.synthetic': 'Keep only the I03 capture allowlist',
                   'capture.genuine': 'Keep only the I03 capture allowlist', unmatched: 'Count pending classification']
def topic = processors['Select C02 topic and strip private routing metadata'].properties
assert 'blr.publish.genuine' ==~ topic['Delete Attributes Expression']
assert topic['blr.normal.topic'] == '#{Normal topic}'
assert topic['blr.replay.topic'] == '#{Replay topic}'
assert defaults['Normal topic'] != defaults['Replay topic']

def queries = (targets.keySet() - 'unmatched').collectEntries {
    [(it): Query.prepareWithParametersPreEvaluated(router.properties[it])]
}
def routes = { source, overrides ->
    def parameters = defaults + overrides
    def attrs = ['blr.tags': '["en"]'] + source
    bindings.each { attribute, parameter ->
        def value = parameters[parameter.substring(2, parameter.length() - 1)]
        if (value != null) attrs[attribute] = value
    }
    def matches = queries.findAll { name, query ->
        query.evaluateExpressions(new StandardEvaluationContext(attrs), null) == 'true'
    }
    matches ? matches.keySet() : ['unmatched'] as Set
}
def expect = { label, source, overrides, expected ->
    def actual = routes(source, overrides)
    assert actual == ([expected] as Set): "$label expected $expected, got $actual"
}
def genuine = ['blr.lane': 'live', 'blr.transport': 'genuine']
def synthetic = ['blr.lane': 'live', 'blr.transport': 'synthetic']
def authorized = ['Allow genuine publication': 'true']
def capture = ['Capture mode': 'true']
def captureAuthorized = ['Allow genuine capture': 'true']

expect('Defaults deny genuine-labelled fixtures', genuine, [:], 'unmatched')
expect('Explicit authorization publishes', genuine, authorized, 'publish')
for (def value : [null, '', 'TRUE', '"true"']) {
    expect('Publication requires literal true', genuine, ['Allow genuine publication': value], 'unmatched')
}
for (def value : [null, '', 'FALSE', '"false"', 'invalid']) {
    expect('Capture mode must be literally false for genuine publication', genuine,
           authorized + ['Capture mode': value], 'unmatched')
}
expect('Capture mode blocks publication', genuine, authorized + capture, 'unmatched')
expect('Genuine capture uses its own authorization', genuine, capture + captureAuthorized, 'capture.genuine')
expect('Both flags still route only to capture', genuine, authorized + capture + captureAuthorized, 'capture.genuine')
expect('Capture authorization does not authorize publication', genuine, captureAuthorized, 'unmatched')
expect('Empty tags still filter', genuine + ['blr.tags': '[]'], authorized + captureAuthorized, 'filtered')
expect('Synthetic live publishes by default', synthetic, [:], 'publish')
expect('Synthetic live captures in capture mode', synthetic, authorized + capture, 'capture.synthetic')

def topicQuery = Query.prepareWithParametersPreEvaluated(processors['Publish one C01 value with broker ACK'].properties.topic)
['manual': 'Normal topic', 'recorded': 'Replay topic'].each { lane, parameter ->
    def source = ['blr.lane': lane]
    expect("$lane publishes by default", source, [:], 'publish')
    expect("$lane continues to publish with genuine authorization", source, authorized, 'publish')
    expect("$lane still has no route in capture mode", source, authorized + capture, 'unmatched')
    def topicAttrs = source + ['blr.normal.topic': defaults['Normal topic'], 'blr.replay.topic': defaults['Replay topic']]
    def selected = topicQuery.evaluateExpressions(new StandardEvaluationContext(topicAttrs), null)
    assert selected == defaults[parameter]
}
println "PASS ${exportFile.name}: G02 denial, publication, capture separation, and synthetic live/manual/replay routing."
