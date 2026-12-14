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


def build(api, name, parameters):
    root = api.call("/flow/process-groups/root")["processGroupFlow"]["id"]
    if any(group["component"]["name"] == name for group in api.call(f"/process-groups/{root}/process-groups")["processGroups"]):
        raise ValueError("A process group already has that name.")
    context = api.call("/parameter-contexts", entity({"name": f"{name} settings", "parameters": [
        {"parameter": {"name": key, "value": value or None, "sensitive": False}} for key, value in parameters.items()
    ]}))["id"]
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

    def socket_service(key, name, endpoint):
        base = component(name, "org.apache.nifi.websocket.jetty.JettyWebSocketClient", "nifi-websocket-services-jetty-nar")
        properties = {"websocket-uri": endpoint, "connection-timeout": "3 sec", "connection-attempt-timeout": "3",
                      "session-maintenance-interval": "2 sec", "max-text-message-size": "128 KB",
                      "max-binary-message-size": "128 KB"}
        result = api.call(parent + "/controller-services", entity({**base, "properties": properties}))
        services[key] = result["id"]

    def edge(src, destinations, *relationships, limit=100):
        dest_id, dest_type = (hold, "OUTPUT_PORT") if destinations == "hold" else (processors[destinations], "PROCESSOR")
        payload = {"source": {"id": processors[src], "type": "PROCESSOR", "groupId": group},
                   "destination": {"id": dest_id, "type": dest_type, "groupId": group},
                   "selectedRelationships": relationships, "backPressureObjectThreshold": limit,
                   "backPressureDataSizeThreshold": "8 MB", "flowFileExpiration": "0 sec", "zIndex": 0}
        connected = api.call(parent + "/connections", entity(payload))
        connections[f"{src}:{destinations}"] = connected["id"]

    def script(key, name, script_name, x, y, props, auto=()):
        proc(key, name, "ExecuteGroovyScript", x, y,
             {"groovyx-script-file": "#{Script directory}/" + script_name, **props},
             bundle="groovyx", namespace="groovyx", auto=auto)

    def counter(key, x, y):
        proc(key, "Count " + key.replace("_", " "), "UpdateCounter", x, y,
             {"counter-name": "BLR " + key, "delta": "1"})

    for key, endpoint in (("mock", "#{Synthetic socket}"), ("genuine", "#{Genuine socket}")):
        socket_service(key, key.title() + " Jetty client", endpoint)
        proc(key, key.title() + " WebSocket", "ConnectWebSocket", 0, 50 if key == "mock" else 245,
             {"websocket-client-controller-service": services[key], "websocket-client-id": "blr-" + key},
             bundle="websocket-processors", namespace="websocket", auto=("connected", "success"))
    configure(api, f"/processors/{processors['genuine']}", state="DISABLED")
    proc("live_lane", "Set live adapter lane", "UpdateAttribute", 410, 50, {"blr.lane": "live"})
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
    script("normalize", "Validate C01 and normalize private ingress", "ingress.groovy", 820, 245,
           {"Task": "normalize", "KeyFile": "#{HMAC file}", "Profile": "#{Cache profile}",
            "SchemaVersion": "#{Schema version}", "Reference": "#{Fixed live fixture clock}", "ReadyDir": "#{Manual ready}",
            "groovyx-additional-classpath": "#{Jackson directory}/jackson-*.jar"})
    counter("received", 1230, 245)
    proc("disposition", "Route valid, filtered and invalid", "RouteOnAttribute", 1640, 245,
         {state: "${blr.disposition:equals('" + state + "')}" for state in ("valid", "filtered", "invalid")})
    script("cache", "Detect duplicate private identities", "deduplicate.groovy", 2050, 245,
           {"Capacity": "#{Cache entries}", "AgeSeconds": "#{Cache TTL seconds}"})
    proc("admission", "Route duplicate or admitted", "RouteOnAttribute", 2460, 245,
         {state: "${blr.disposition:equals('" + state + "')}" for state in ("duplicate", "admitted")})
    proc("extract", "Extract safe JSONPath fields", "EvaluateJsonPath", 2870, 245,
         {"Destination": "flowfile-attribute", "Return Type": "scalar", "Path Not Found Behavior": "skip",
          "blr.mode": "$.source_mode", "blr.first.language": "$.languages[0]"})
    proc("topic", "Select C02 topic and strip private routing metadata", "UpdateAttribute", 3280, 245,
         {"blr.normal.topic": "#{Normal topic}", "blr.replay.topic": "#{Replay topic}", "filename": "${uuid}.json",
          "Delete Attributes Expression": r"blr\.(identity|digest|line|reference)|websocket\..*|absolute\.path|path"})
    counter("admitted", 3690, 245)
    proc("publish", "Publish one C01 value with broker ACK", "PublishKafka_2_6", 4100, 245,
         {"bootstrap.servers": "#{Kafka brokers}",
          "topic": "${blr.mode:equals('recorded'):ifElse(${blr.replay.topic},${blr.normal.topic})}",
          "acks": "all", "use-transactions": "false",
          "security.protocol": "PLAINTEXT", "enable.idempotence": "true", "retries": "3",
          "request.timeout.ms": "3000", "delivery.timeout.ms": "10000", "max.block.ms": "3 sec"},
         bundle="kafka-2-6", namespace="kafka.pubsub")
    proc("retry", "Retry already admitted publication twice", "RetryFlowFile", 4100, 450,
         {"retry-attribute": "blr.publish.retries", "maximum-retries": "2", "penalize-retries": "true"})
    for index, key in enumerate(("filtered", "invalid", "duplicate", "acknowledged", "publish_failed",
                                 "pending_classification", "source_failure", "adapter_failure")):
        counter(key, 1640 + index * 410, 830)
    script("cleanup", "Release terminal manual claim", "ingress.groovy", 4100, 1030,
           {"Task": "cleanup", "ReadyDir": "#{Manual ready}",
            "groovyx-additional-classpath": "#{Jackson directory}/jackson-*.jar"}, auto=("success",))
    hold = api.call(parent + "/output-ports", entity({"name": "Hold for operator reconciliation", "position": {"x": 4920, "y": 1030}}))["id"]

    for key in ("mock", "genuine"):
        edge(key, "live_lane", "text message", "binary message")
        edge(key, "source_failure", "failure")
    for left, right in (("live_lane", "normalize"), ("manual", "manual_lane"), ("manual_lane", "normalize"),
                        ("replay", "split"), ("split", "pace"), ("pace", "normalize"), ("normalize", "received"),
                        ("received", "disposition"), ("cache", "admission"), ("topic", "admitted")):
        edge(left, right, "success")
    for state in ("filtered", "invalid"):
        edge("disposition", state, state)
    edge("disposition", "cache", "valid")
    edge("disposition", "pending_classification", "unmatched")
    edge("cache", "pending_classification", "failure")
    edge("admission", "extract", "admitted")
    edge("admission", "duplicate", "duplicate")
    edge("admission", "pending_classification", "unmatched")
    edge("extract", "topic", "matched")
    edge("extract", "pending_classification", "failure", "unmatched")
    edge("admitted", "publish", "success", limit=2)
    edge("publish", "acknowledged", "success")
    edge("publish", "retry", "failure")
    edge("retry", "publish", "retry")
    edge("retry", "publish_failed", "failure", "retries_exceeded")
    for key in ("split", "pace", "normalize", "cleanup"):
        edge(key, "adapter_failure", "failure")
    for key in ("filtered", "invalid", "duplicate", "acknowledged"):
        edge(key, "cleanup", "success")
    for key in ("publish_failed", "pending_classification", "source_failure", "adapter_failure"):
        edge(key, "hold", "success")
    return {"root": root, "group": group, "processors": processors, "services": services,
            "connections": connections, "hold": hold}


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
