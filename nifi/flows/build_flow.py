"""Create the stopped WP02 backup group on an explicitly selected local NiFi API."""

import argparse
import json
import os
from pathlib import Path
import ssl
import sys
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[2]
PROJECT = json.loads((ROOT / "config/project.example.json").read_text())
VERSION = "1.28.1"
CACHE_PORT = "14559"  # Keep aligned with the dedicated WSL guest firewall rule.
CACHE_SERVICES = ("cache_server_tls", "cache_client_tls", "cache_server", "cache_client")
SENSITIVE_PARAMETERS = {"Cache server store password", "Cache client store password"}
DEFAULTS = {
    "Kafka brokers": PROJECT["bootstrap_servers"], "Normal topic": PROJECT["topic"] + "-test-a",
    "Replay topic": PROJECT["topic"] + "-test-a-replay", "Schema version": str(PROJECT["schema_version"]),
    "Synthetic socket": "ws://127.0.0.1:18765", "Genuine socket": (
        "wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post"),
    "Manual ready": "/configure/blr/inbox/ready", "Replay inbox": "/configure/blr/replay/inbox",
    "Replay manifest": "/configure/blr/replay/session.manifest.json", "HMAC file": "/configure/blr/private.key",
    "Script directory": "/configure/blr/nifi/flows", "Jackson directory": "/configure/blr/installed/jackson",
    "Fixed live fixture clock": "", "Allow genuine replay": "false", "Cache profile": "wp02-isolated",
    "Cache entries": "100", "Cache TTL seconds": "120",
    "Cache server keystore": "/configure/blr/cache/server.p12",
    "Cache server truststore": "/configure/blr/cache/server-trust.p12",
    "Cache server store password": "",
    "Cache client keystore": "/configure/blr/cache/client.p12",
    "Cache client truststore": "/configure/blr/cache/client-trust.p12",
    "Cache client store password": "",
    "Capture mode": "false", "Allow genuine capture": "false", "Allow genuine publication": "false",
    "Capture directory": "/configure/blr/capture",
}


class API:
    def __init__(self, url, ca_file=None):
        parsed = urlsplit(url)
        if (parsed.hostname not in {"127.0.0.1", "localhost"} or parsed.scheme not in {"http", "https"}
                or parsed.username or parsed.password or parsed.path.rstrip("/") != "/nifi-api" or parsed.query):
            raise ValueError("Use the local NiFi /nifi-api endpoint.")
        self.url = url.rstrip("/")
        self.context = ssl.create_default_context(cafile=ca_file) if parsed.scheme == "https" else None

    def call(self, resource, value=None, method=None):
        headers = {}
        token = os.environ.get("NIFI_ACCESS_TOKEN") if self.context else None
        if token:
            headers["Authorization"] = "Bearer " + token
        data = None
        if value is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(value).encode()
        request = Request(self.url + resource, data=data, headers=headers, method=method)
        try:
            with urlopen(request, context=self.context, timeout=15) as response:
                return json.load(response)
        except HTTPError as error:
            raise RuntimeError(f"NiFi {request.get_method()} {resource.split('?')[0]} returned HTTP {error.code}.") from None


def entity(component):
    return {"revision": {"version": 0}, "component": component}


def configure(api, resource, **changes):
    current = api.call(resource)
    return api.call(resource, {"revision": current["revision"], "component": {"id": current["id"], **changes}}, "PUT")


def context_parameters(parameters):
    return [{"parameter": {"name": key, "value": value or None, "sensitive": key in SENSITIVE_PARAMETERS}}
            for key, value in parameters.items()]


def build(api, name, parameters):
    root = api.call("/flow/process-groups/root")["processGroupFlow"]["id"]
    if any(group["component"]["name"] == name for group in api.call(f"/process-groups/{root}/process-groups")["processGroups"]):
        raise ValueError("A process group already has that name.")
    context = api.call("/parameter-contexts", entity({"name": f"{name} settings",
                                                       "parameters": context_parameters(parameters)}))["id"]
    group = api.call(f"/process-groups/{root}/process-groups", entity({"name": name, "position": {"x": 0, "y": 0},
                                                                     "parameterContext": {"id": context}}))["id"]
    parent = f"/process-groups/{group}"
    processors = {}
    services = {}
    connections = {}

    def component(name, full_type, bundle):
        return {"name": name, "type": full_type, "bundle": {"group": "org.apache.nifi", "artifact": bundle,
                                                            "version": VERSION}}

    def proc(key, name, short, x, y, props=None, *, bundle="standard", namespace="standard", auto=(), schedule="0 sec"):
        if short == "UpdateAttribute":
            bundle, namespace = "update-attribute", "attributes"
        base = component(name, f"org.apache.nifi.processors.{namespace}.{short}", f"nifi-{bundle}-nar")
        config = {"properties": props or {}, "schedulingPeriod": schedule, "concurrentlySchedulableTaskCount": 1,
                  "autoTerminatedRelationships": auto, "penaltyDuration": "2 sec", "yieldDuration": "1 sec"}
        result = api.call(parent + "/processors", entity({**base, "position": {"x": x, "y": y}, "config": config}))
        processors[key] = result["id"]
        return result["id"]

    def service(key, name, full_type, bundle, properties):
        base = component(name, full_type, bundle)
        result = api.call(parent + "/controller-services", entity({**base, "properties": properties}))
        services[key] = result["id"]
        return result["id"]

    def connectable(key):
        identifier, kind = special_endpoints[key] if key in special_endpoints else (processors[key], "PROCESSOR")
        return {"id": identifier, "type": kind, "groupId": group}

    def edge(src, destination, *relationships, limit=100):
        payload = {"source": connectable(src), "destination": connectable(destination),
                   "selectedRelationships": relationships, "backPressureObjectThreshold": limit,
                   "backPressureDataSizeThreshold": "8 MB", "flowFileExpiration": "0 sec", "zIndex": 0}
        connected = api.call(parent + "/connections", entity(payload))
        connections[f"{src}:{destination}"] = connected["id"]

    def script(key, name, script_name, x, y, props, auto=()):
        proc(key, name, "ExecuteGroovyScript", x, y,
             {"groovyx-script-file": "#{Script directory}/" + script_name, **props},
             bundle="groovyx", namespace="groovyx", auto=auto)

    def counter(key, x, y):
        proc(key, "Count " + key.replace("_", " "), "UpdateCounter", x, y,
             {"counter-name": "BLR " + key, "delta": "1"})

    def eq(name, value):
        return "${" + name + ":replaceNull(''):replaceAll('^\"|\"$',''):equals('" + value + "')}"

    def negate(condition):
        return condition[:-1] + ":not()}"

    def combine(op, first, *others):
        return first[:-1] + "".join(f":{op}({item})" for item in others) + "}"

    for key, endpoint in (("mock", "#{Synthetic socket}"), ("genuine", "#{Genuine socket}")):
        service(key, key.title() + " Jetty client", "org.apache.nifi.websocket.jetty.JettyWebSocketClient",
                "nifi-websocket-services-jetty-nar",
                {"websocket-uri": endpoint, "connection-timeout": "3 sec", "connection-attempt-timeout": "3",
                 "session-maintenance-interval": "2 sec", "max-text-message-size": "128 KB",
                 "max-binary-message-size": "128 KB"})
        proc(key, key.title() + " WebSocket", "ConnectWebSocket", 0, 50 if key == "mock" else 245,
             {"websocket-client-controller-service": services[key], "websocket-client-id": "blr-" + key},
             bundle="websocket-processors", namespace="websocket", auto=("connected", "success"))
    configure(api, f"/processors/{processors['genuine']}", state="DISABLED")
    proc("live_lane", "Set synthetic live lane", "UpdateAttribute", 410, 50,
         {"blr.lane": "live", "blr.transport": "synthetic"})
    proc("genuine_lane", "Set approved genuine lane", "UpdateAttribute", 410, 245,
         {"blr.lane": "live", "blr.transport": "genuine"})
    proc("manual", "Read complete manual ready files", "GetFile", 0, 440,
         {"Input Directory": "#{Manual ready}", "Keep Source File": "true", "File Filter": r"[^.].*\.json",
          "Recurse Subdirectories": "false", "Batch Size": "1", "Polling Interval": "1 sec"}, schedule="1 sec")
    proc("manual_lane", "Set manual adapter lane", "UpdateAttribute", 410, 440, {"blr.lane": "manual"})
    proc("replay", "Read staged minimized replay", "GetFile", 0, 635,
         {"Input Directory": "#{Replay inbox}", "Keep Source File": "false", "File Filter": r"[^.].*\.jsonl",
          "Recurse Subdirectories": "false", "Batch Size": "1", "Polling Interval": "1 sec"}, schedule="1 sec")
    script("split", "Verify manifest and number replay lines", "ingress.groovy", 410, 635,
           {"Task": "split_replay", "Manifest": "#{Replay manifest}", "AllowGenuineReplay": "#{Allow genuine replay}",
            "groovyx-additional-classpath": "#{Jackson directory}/jackson-*.jar"})
    proc("pace", "Pace recorded lines", "ControlRate", 820, 635,
         {"Rate Control Criteria": "flowfile count", "Maximum Rate": "10", "Time Duration": "1 sec"})
    script("prepare", "Validate bytes and prepare typed fields", "ingress.groovy", 820, 245,
           {"Task": "prepare", "Reference": "#{Fixed live fixture clock}", "ReadyDir": "#{Manual ready}",
            "groovyx-additional-classpath": "#{Jackson directory}/jackson-*.jar"})
    counter("received", 1230, 245)
    proc("extract", "Extract provider routing fields and language array", "EvaluateJsonPath", 1640, 245,
         {"Destination": "flowfile-attribute", "Return Type": "json", "Path Not Found Behavior": "skip",
          "blr.kind": "$.kind", "blr.collection": "$.collection", "blr.operation": "$.operation", "blr.tags": "$.tags"})
    manual = eq("blr.lane", "manual")
    commit = eq("blr.kind", "commit")
    post = eq("blr.collection", "app.bsky.feed.post")
    create = eq("blr.operation", "create")
    outside = combine("or", combine("and", negate(eq("blr.kind", "missing")), negate(commit)),
                      combine("and", commit, negate(eq("blr.collection", "missing")), negate(post)),
                      combine("and", commit, post, negate(eq("blr.operation", "missing")), negate(create)))
    proc("disposition", "Filter non-post and non-create events", "RouteOnAttribute", 2050, 245,
         {"eligible": combine("and", eq("blr.types.ok", "true"), combine("or", manual, combine("and", commit, post, create))),
          "filtered": combine("and", negate(manual), negate(eq("blr.reason", "invalid_minimized_shape")), outside)})
    empty = "${blr.tags:equals('[]')}"
    capture = eq("blr.capture.mode", "true")
    genuine = eq("blr.transport", "genuine")
    # Only the literal publication and capture settings can authorize genuine publication.
    genuine_publish = combine("and", "${blr.publish.genuine:equals('true')}",
                              "${blr.capture.mode:equals('false')}")
    proc("capture_switch", "Set capture trial controls", "UpdateAttribute", 2460, 245,
         {"blr.capture.mode": "#{Capture mode}", "blr.capture.genuine": "#{Allow genuine capture}",
          "blr.publish.genuine": "#{Allow genuine publication}"})
    proc("language_filter", "Filter empty tags and select publish or capture", "RouteOnAttribute", 2870, 245,
         {"filtered": empty,
          "publish": combine("and", negate(empty), negate(capture), combine("or", negate(genuine), genuine_publish)),
          "capture.synthetic": combine("and", negate(empty), capture, eq("blr.transport", "synthetic")),
          "capture.genuine": combine("and", negate(empty), capture, genuine, eq("blr.capture.genuine", "true"))})
    proc("normalize", "Lowercase tags and keep primary language codes", "UpdateAttribute", 3280, 245,
         {"blr.primary.tags": "${blr.tags:replace('I','i'):toLower():replace('_','-'):replaceAll('-[a-z0-9-]+(?=\")','')}"})
    script("finish", "Distinct tags, cap and private HMAC", "ingress.groovy", 3690, 245,
           {"Task": "finish", "KeyFile": "#{HMAC file}", "Profile": "#{Cache profile}",
            "SchemaVersion": "#{Schema version}", "groovyx-additional-classpath": "#{Jackson directory}/jackson-*.jar"})
    for role in ("server", "client"):
        password = "#{Cache " + role + " store password}"
        service(f"cache_{role}_tls", f"Cache {role} restricted TLS", "org.apache.nifi.ssl.StandardRestrictedSSLContextService",
                "nifi-ssl-context-service-nar",
                {"Keystore Filename": "#{Cache " + role + " keystore}", "Keystore Type": "PKCS12",
                 "Keystore Password": password, "Truststore Filename": "#{Cache " + role + " truststore}",
                 "Truststore Password": password, "Truststore Type": "PKCS12", "SSL Protocol": "TLSv1.2"})
    cache_bundle = "nifi-distributed-cache-services-nar"
    # Controller services are created disabled. Apply and verify the guest firewall before enabling them.
    service("cache_server", "Loopback-guarded in-memory cache server",
            "org.apache.nifi.distributed.cache.server.map.DistributedMapCacheServer", cache_bundle,
            {"Port": CACHE_PORT, "SSL Context Service": services["cache_server_tls"],
             "Maximum Cache Entries": "#{Cache entries}", "Eviction Strategy": "First In, First Out",
             "maximum-read-size": "1 MB"})
    client = service("cache_client", "Mutually authenticated loopback cache client",
                     "org.apache.nifi.distributed.cache.client.DistributedMapCacheClientService", cache_bundle,
                     {"Server Hostname": "127.0.0.1", "Server Port": CACHE_PORT,
                      "SSL Context Service": services["cache_client_tls"], "Communications Timeout": "3 sec"})
    proc("cache", "Detect duplicates by private scoped identity", "DetectDuplicate", 4100, 245,
         {"Distributed Cache Service": client, "Cache Entry Identifier": "${blr.identity}",
          "FlowFile Description": "BLR event", "Age Off Duration": "#{Cache TTL seconds} sec",
          "Cache The Entry Identifier": "true"})
    proc("topic", "Select C02 topic and strip private routing metadata", "UpdateAttribute", 4920, 245,
         {"blr.normal.topic": "#{Normal topic}", "blr.replay.topic": "#{Replay topic}", "filename": "${uuid}.json",
          "Delete Attributes Expression": (r"blr\.(identity|digest|line|reference|tags|primary\.tags|kind|collection|"
                                           r"operation|transport|types\.ok|capture\..*|publish\.genuine)|websocket\..*|absolute\.path|path")})
    counter("admitted", 5330, 245)
    proc("publish", "Publish one C01 value with broker ACK", "PublishKafka_2_6", 5740, 245,
         {"bootstrap.servers": "#{Kafka brokers}",
          "topic": "${blr.lane:equals('recorded'):ifElse(${blr.replay.topic},${blr.normal.topic})}",
          "acks": "all", "use-transactions": "false",
          "security.protocol": "PLAINTEXT", "enable.idempotence": "true", "retries": "3",
          "request.timeout.ms": "3000", "delivery.timeout.ms": "10000", "max.block.ms": "3 sec"},
         bundle="kafka-2-6", namespace="kafka.pubsub")
    proc("retry", "Retry already admitted publication twice", "RetryFlowFile", 5740, 450,
         {"retry-attribute": "blr.publish.retries", "maximum-retries": "2", "penalize-retries": "true"})
    jackson = {"groovyx-additional-classpath": "#{Jackson directory}/jackson-*.jar"}
    script("minimize", "Keep only the I03 capture allowlist", "ingress.groovy", 2870, 50,
           {"Task": "minimize", "AllowGenuineCapture": "#{Allow genuine capture}", **jackson})
    proc("merge_capture", "Close a bounded JSONL batch", "MergeContent", 3280, 50,
         {"Merge Strategy": "Bin-Packing Algorithm", "Merge Format": "Binary Concatenation",
          "Correlation Attribute Name": "blr.capture.provenance", "Minimum Number of Entries": "2",
          "Maximum Number of Entries": "1000", "Maximum Group Size": "16 MB", "Max Bin Age": "3 sec"},
         auto=("original",))
    script("seal_capture", "Seal capture and calculate digest", "ingress.groovy", 3690, 50,
           {"Task": "seal", "CaptureEndpoint": "#{Synthetic socket}", "GenuineEndpoint": "#{Genuine socket}", **jackson})
    put = {"Directory": "#{Capture directory}", "Conflict Resolution Strategy": "fail",
           "Create Missing Directories": "false", "Permissions": "600"}
    proc("archive", "Write closed I03 JSONL", "PutFile", 4100, 50, put)
    script("manifest", "Release manifest after capture is written", "ingress.groovy", 4510, 50,
           {"Task": "manifest", **jackson})
    proc("archive_manifest", "Write compatible I03 manifest", "PutFile", 4920, 50, put, auto=("success",))
    for index, key in enumerate(("filtered", "invalid", "duplicate", "acknowledged", "publish_failed",
                                 "pending_classification", "source_failure", "adapter_failure")):
        counter(key, 1640 + index * 410, 830)
    script("cleanup", "Release terminal manual claim", "ingress.groovy", 4100, 1030,
           {"Task": "cleanup", "ReadyDir": "#{Manual ready}",
            "groovyx-additional-classpath": "#{Jackson directory}/jackson-*.jar"}, auto=("success",))
    hold = api.call(parent + "/output-ports", entity({"name": "Hold for operator reconciliation", "position": {"x": 4920, "y": 1030}}))["id"]
    terminal = api.call(parent + "/funnels", entity({"position": {"x": 3050, "y": 1000}}))["id"]
    special_endpoints = {"hold": (hold, "OUTPUT_PORT"), "terminal": (terminal, "FUNNEL")}

    for key, lane in (("mock", "live_lane"), ("genuine", "genuine_lane")):
        edge(key, lane, "text message", "binary message")
        edge(key, "source_failure", "failure")
    for left, right in (("live_lane", "prepare"), ("genuine_lane", "prepare"), ("manual", "manual_lane"),
                        ("manual_lane", "prepare"), ("replay", "split"), ("split", "pace"), ("pace", "prepare"),
                        ("prepare", "received"), ("received", "extract"), ("capture_switch", "language_filter"),
                        ("normalize", "finish"), ("finish", "cache"), ("topic", "admitted"),
                        ("minimize", "merge_capture"), ("seal_capture", "archive"), ("archive", "manifest"),
                        ("manifest", "archive_manifest")):
        edge(left, right, "success")
    edge("extract", "disposition", "matched")
    edge("disposition", "filtered", "filtered")
    edge("disposition", "invalid", "unmatched")
    edge("disposition", "capture_switch", "eligible")
    edge("language_filter", "filtered", "filtered")
    edge("language_filter", "normalize", "publish")
    edge("language_filter", "minimize", "capture.synthetic", "capture.genuine")
    edge("language_filter", "pending_classification", "unmatched")
    edge("merge_capture", "seal_capture", "merged")
    edge("cache", "pending_classification", "failure")
    edge("cache", "topic", "non-duplicate")
    edge("cache", "duplicate", "duplicate")
    edge("extract", "pending_classification", "failure", "unmatched")
    edge("admitted", "publish", "success", limit=2)
    edge("publish", "acknowledged", "success")
    edge("publish", "retry", "failure")
    edge("retry", "publish", "retry")
    edge("retry", "publish_failed", "failure", "retries_exceeded")
    for key in ("split", "pace", "prepare", "finish", "cleanup", "minimize", "merge_capture", "seal_capture", "archive",
                "manifest", "archive_manifest"):
        edge(key, "adapter_failure", "failure")
    for key in ("filtered", "invalid", "duplicate", "acknowledged"):
        edge(key, "terminal", "success")
    edge("terminal", "cleanup")
    for key in ("publish_failed", "pending_classification", "source_failure", "adapter_failure"):
        edge(key, "hold", "success")
    return {"root": root, "group": group, "processors": processors, "services": services,
            "connections": connections, "terminal": terminal, "hold": hold}


def export(api, group, output):
    result = api.call(f"/process-groups/{group}/download?includeReferencedServices=true")
    for context in result.get("parameterContexts", {}).values():
        for parameter in context.get("parameters", []):
            parameter["value"] = DEFAULTS[parameter["name"]] or None
    output.write_text(json.dumps(result, indent=2, ensure_ascii=True) + "\n", encoding="utf-8")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--api", required=True)
    cli.add_argument("--name", default="BLR WP02 Backup")
    cli.add_argument("--parameters", type=Path)
    cli.add_argument("--export", type=Path)
    cli.add_argument("--ca-file", type=Path)
    args = cli.parse_args()
    try:
        overrides = json.loads(args.parameters.read_text()) if args.parameters else {}
        if not isinstance(overrides, dict) or not overrides.keys() <= DEFAULTS.keys():
            raise ValueError("Unknown NiFi parameter name.")
        api = API(args.api, args.ca_file)
        ids = build(api, args.name, DEFAULTS | overrides)
        if args.export:
            export(api, ids["group"], args.export)
        print(json.dumps(ids))
    except (RuntimeError, OSError, ValueError) as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
