"""Compare the stock canvas export with the builder without starting services."""

import json
from pathlib import Path
import sys
import unittest

FLOWS = Path(__file__).resolve().parents[2] / "nifi/flows"
sys.path.insert(0, str(FLOWS))

import build_flow
from canvas_layout import BENDS, FUNNEL, HOLD, POSITIONS, point, stage_labels


class RecordingAPI:
    def __init__(self):
        self.created = {}

    def call(self, resource, value=None, method=None):
        if resource == "/flow/process-groups/root":
            return {"processGroupFlow": {"id": "root"}}
        if resource == "/process-groups/root/process-groups" and not value:
            return {"processGroups": []}
        if value is None:
            return {"id": resource.rsplit("/", 1)[1], "revision": {"version": 0}}
        if method == "PUT":
            return {}
        kind = resource.rsplit("/", 1)[1]
        items = self.created.setdefault(kind, {})
        identity = f"{kind}-{len(items)}"
        items[identity] = value["component"]
        return {"id": identity}


class CanvasTest(unittest.TestCase):
    def test_builder_and_export_share_graph_and_geometry(self):
        api = RecordingAPI()
        build_flow.build(api, "Presentation test", build_flow.DEFAULTS)
        expected = json.loads((FLOWS / "mode-a-backup.json").read_text())["flowContents"]
        self.assertEqual([len(expected[t]) for t in ("processors", "connections", "controllerServices", "funnels", "outputPorts")],
                         [37, 59, 6, 1, 1])
        self.assertEqual(set(POSITIONS), {p["name"] for p in expected["processors"]} | {FUNNEL, HOLD})
        for key, export_key, names in (("processors", "processors", None), ("funnels", "funnels", [FUNNEL]),
                                       ("output-ports", "outputPorts", [HOLD])):
            built = {name: item["position"] for name, item in
                     zip(names or [p["name"] for p in api.created[key].values()], api.created[key].values())}
            saved = {name: item["position"] for name, item in
                     zip(names or [p["name"] for p in expected[export_key]], expected[export_key])}
            self.assertEqual(built, saved)
        built_labels = sorted(api.created["labels"].values(), key=lambda item: item["label"])
        self.assertEqual(built_labels, sorted(stage_labels(), key=lambda item: item["label"]))
        self.assertEqual(built_labels, sorted(({k: label[k] for k in built_labels[0]} for label in expected["labels"]),
                                             key=lambda item: item["label"]))

        names = {identity: item["name"] for identity, item in api.created["processors"].items()}
        names.update({next(iter(api.created["funnels"])): FUNNEL, next(iter(api.created["output-ports"])): HOLD})

        def edge_signature(edge, name):
            ends = tuple(name(edge[side]) for side in ("source", "destination"))
            self.assertEqual(edge.get("bends", []), [point(bend) for bend in BENDS.get(ends, ())])
            relationships = tuple(sorted(r for r in edge["selectedRelationships"] if r))
            return (*ends, relationships, edge["backPressureObjectThreshold"], edge["backPressureDataSizeThreshold"],
                    edge["flowFileExpiration"])

        built = [edge_signature(edge, lambda obj: names[obj["id"]]) for edge in api.created["connections"].values()]
        saved = [edge_signature(edge, lambda obj: obj.get("name") or FUNNEL) for edge in expected["connections"]]
        self.assertCountEqual(built, saved)
        self.assertLessEqual(set(BENDS), {edge[:2] for edge in built})


if __name__ == "__main__":
    unittest.main()
